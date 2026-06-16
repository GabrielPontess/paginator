use crossbeam_channel::{Receiver, Sender, bounded, unbounded};
use crossterm::{
    event::{self, Event as CrosstermEvent, KeyCode},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use env_logger::Builder;
use log::{LevelFilter, debug, error, info, warn};
use ratatui::{
    Terminal,
    backend::CrosstermBackend,
    layout::{Constraint, Direction, Layout},
    style::{Color, Style},
    text::Line,
    widgets::{Block, Borders, Cell, Gauge, Paragraph, Row, Table, Wrap},
};
use std::{
    collections::VecDeque,
    env,
    io,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use walkdir::WalkDir;

const RECENT_RESULTS_LIMIT: usize = 12;
const RECENT_ERRORS_LIMIT: usize = 8;

fn main() {
    if let Err(err) = run() {
        error!("Falha fatal: {err}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), AppError> {
    init_logger();

    let config = AppConfig::from_args(env::args().skip(1))?;
    let worker_count = config.worker_count;
    let pipeline = start_pipeline(&config.target_dir, worker_count);

    match config.mode {
        Mode::Batch => run_batch(pipeline, &config.target_dir, worker_count),
        Mode::Tui => run_tui(pipeline, &config.target_dir, worker_count),
    }
}

fn init_logger() {
    let mut builder = Builder::from_default_env();

    if env::var("RUST_LOG").is_err() {
        builder.filter_level(LevelFilter::Info);
    }

    builder.init();
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Mode {
    Batch,
    Tui,
}

#[derive(Debug)]
struct AppConfig {
    mode: Mode,
    target_dir: PathBuf,
    worker_count: usize,
}

impl AppConfig {
    fn from_args<I>(args: I) -> Result<Self, AppError>
    where
        I: IntoIterator<Item = String>,
    {
        let mut mode = Mode::Tui;
        let mut target_dir = PathBuf::from(".");
        let mut explicit_workers = None;

        let mut args = args.into_iter();
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--tui" => mode = Mode::Tui,
                "--batch" => mode = Mode::Batch,
                "-h" | "--help" => {
                    print_usage();
                    std::process::exit(0);
                }
                "-w" | "--workers" => {
                    let value = args
                        .next()
                        .ok_or_else(|| AppError::usage("faltou o valor para --workers"))?;
                    let workers = value
                        .parse::<usize>()
                        .map_err(|_| AppError::usage("--workers deve ser um inteiro positivo"))?;
                    if workers == 0 {
                        return Err(AppError::usage("--workers deve ser maior que zero"));
                    }
                    explicit_workers = Some(workers);
                }
                other if other.starts_with('-') => {
                    return Err(AppError::usage(format!("flag desconhecida: {other}")));
                }
                other => target_dir = PathBuf::from(other),
            }
        }

        let worker_count = explicit_workers.unwrap_or_else(default_worker_count);

        Ok(Self {
            mode,
            target_dir,
            worker_count,
        })
    }
}

fn print_usage() {
    eprintln!(
        "Uso: paginator [--batch|--tui] [--workers N] [diretorio]\n\n  Padrao: inicia TUI e mantem logs ativos\n  --tui        Executa dashboard em tempo real\n  --batch      Executa modo de logs e resumo final\n  --workers N  Define quantos workers processam PDFs\n  diretorio    Diretorio raiz para varrer PDFs"
    );
}

fn default_worker_count() -> usize {
    thread::available_parallelism()
        .map(|parallelism| parallelism.get())
        .unwrap_or(4)
        .max(2)
}

#[derive(Debug)]
enum AppError {
    Usage(String),
    Io(io::Error),
}

impl AppError {
    fn usage(message: impl Into<String>) -> Self {
        Self::Usage(message.into())
    }
}

impl From<io::Error> for AppError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

impl std::fmt::Display for AppError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Usage(message) => write!(f, "{message}"),
            Self::Io(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for AppError {}

#[derive(Debug)]
struct PipelineHandles {
    events: Receiver<PipelineEvent>,
    cancel: Arc<AtomicBool>,
}

fn start_pipeline(target_dir: &Path, worker_count: usize) -> PipelineHandles {
    let cancel = Arc::new(AtomicBool::new(false));
    let (jobs_tx, jobs_rx) = bounded::<PathBuf>(worker_count.saturating_mul(8).max(32));
    let (events_tx, events_rx) = unbounded::<PipelineEvent>();

    spawn_scanner(
        target_dir.to_path_buf(),
        jobs_tx,
        events_tx.clone(),
        Arc::clone(&cancel),
    );

    for worker_id in 0..worker_count {
        spawn_worker(
            worker_id,
            jobs_rx.clone(),
            events_tx.clone(),
            Arc::clone(&cancel),
        );
    }

    drop(events_tx);

    PipelineHandles {
        events: events_rx,
        cancel,
    }
}

fn spawn_scanner(
    target_dir: PathBuf,
    jobs_tx: Sender<PathBuf>,
    events_tx: Sender<PipelineEvent>,
    cancel: Arc<AtomicBool>,
) {
    thread::spawn(move || {
        info!("Iniciando scan de {:?}", target_dir);
        for entry in WalkDir::new(&target_dir).into_iter() {
            if cancel.load(Ordering::Relaxed) {
                break;
            }

            match entry {
                Ok(entry) => {
                    let path = entry.into_path();
                    if path.is_file()
                        && path
                            .extension()
                            .is_some_and(|ext| ext.eq_ignore_ascii_case("pdf"))
                    {
                        let _ = events_tx.send(PipelineEvent::FileDiscovered(path.clone()));
                        if jobs_tx.send(path).is_err() {
                            break;
                        }
                    }
                }
                Err(err) => {
                    let _ = events_tx.send(PipelineEvent::ScanError(err.to_string()));
                }
            }
        }

        drop(jobs_tx);
        let _ = events_tx.send(PipelineEvent::ScanCompleted);
    });
}

fn spawn_worker(
    worker_id: usize,
    jobs_rx: Receiver<PathBuf>,
    events_tx: Sender<PipelineEvent>,
    cancel: Arc<AtomicBool>,
) {
    thread::spawn(move || {
        while !cancel.load(Ordering::Relaxed) {
            let Ok(path) = jobs_rx.recv() else {
                break;
            };

            let _ = events_tx.send(PipelineEvent::FileStarted(path.clone()));
            debug!("worker={worker_id} processando {:?}", path);

            let started_at = Instant::now();
            let result = transform_pdf(path, worker_id, started_at.elapsed());
            let _ = events_tx.send(PipelineEvent::FileCompleted(result));
        }
    });
}

fn transform_pdf(path: PathBuf, worker_id: usize, _queued_for: Duration) -> FileResult {
    let started_at = Instant::now();
    let file_size_bytes = std::fs::metadata(&path).map(|metadata| metadata.len()).ok();

    match count_pdf_pages(&path) {
        Ok(page_count) => FileResult {
            path,
            file_size_bytes,
            page_count: Some(page_count),
            duration: started_at.elapsed(),
            worker_id,
            error: None,
        },
        Err(err) => FileResult {
            path,
            file_size_bytes,
            page_count: None,
            duration: started_at.elapsed(),
            worker_id,
            error: Some(err.to_string()),
        },
    }
}

fn run_batch(
    pipeline: PipelineHandles,
    target_dir: &Path,
    worker_count: usize,
) -> Result<(), AppError> {
    let mut stats = AppState::new(target_dir.to_path_buf(), worker_count);

    for event in &pipeline.events {
        stats.apply(event);
    }

    stats.finished = true;
    stats.status_message = "Pipeline finalizado".to_string();

    print_batch_summary(&stats);
    Ok(())
}

fn print_batch_summary(state: &AppState) {
    info!("--------------------------------------------------");
    info!("Pipeline ETL concluido");
    info!("Arquivos descobertos: {}", state.stats.discovered_files);
    info!("Arquivos processados com sucesso: {}", state.stats.successful_files);
    info!("Arquivos com erro: {}", state.stats.failed_files);
    info!("Total de paginas: {}", state.stats.total_pages);
    info!("Throughput medio: {:.2} arquivos/s", state.stats.files_per_second());
    info!("Tempo total: {:.2}s", state.stats.elapsed().as_secs_f64());
    if !state.recent_errors.is_empty() {
        warn!("Erros recentes:");
        for message in &state.recent_errors {
            warn!("{message}");
        }
    }
    info!("--------------------------------------------------");
}

fn run_tui(
    pipeline: PipelineHandles,
    target_dir: &Path,
    worker_count: usize,
) -> Result<(), AppError> {
    let mut tui = TuiSession::new()?;
    let mut state = AppState::new(target_dir.to_path_buf(), worker_count);
    let tick_rate = Duration::from_millis(200);
    let events = pipeline.events;
    let cancel = pipeline.cancel;

    loop {
        while let Ok(event) = events.try_recv() {
            state.apply(event);
        }

        tui.draw(&state)?;

        if event::poll(tick_rate)? {
            if let CrosstermEvent::Key(key) = event::read()? {
                match key.code {
                    KeyCode::Char('q') => {
                        cancel.store(true, Ordering::Relaxed);
                        state.status_message = "Cancelado pelo usuario".to_string();
                        break;
                    }
                    KeyCode::Char('j') => state.scroll_results(1),
                    KeyCode::Char('k') => state.scroll_results(-1),
                    _ => {}
                }
            }
        }

        if state.finished {
            break;
        }
    }

    tui.restore()?;
    print_batch_summary(&state);
    Ok(())
}

struct TuiSession {
    terminal: Terminal<CrosstermBackend<io::Stdout>>,
}

impl TuiSession {
    fn new() -> Result<Self, AppError> {
        enable_raw_mode()?;
        let mut stdout = io::stdout();
        execute!(stdout, EnterAlternateScreen)?;
        let backend = CrosstermBackend::new(stdout);
        let terminal = Terminal::new(backend)?;
        Ok(Self { terminal })
    }

    fn draw(&mut self, state: &AppState) -> Result<(), AppError> {
        self.terminal.draw(|frame| {
            let layout = Layout::default()
                .direction(Direction::Vertical)
                .constraints([
                    Constraint::Length(3),
                    Constraint::Length(5),
                    Constraint::Min(8),
                    Constraint::Length(8),
                ])
                .split(frame.area());

            let header = Paragraph::new(vec![
                Line::from(format!("Diretorio: {}", state.target_dir.display())),
                Line::from(format!(
                    "Status: {} | Workers: {} | Ativos: {} | Fila aprox.: {} | q sai / j-k navega",
                    state.status_message,
                    state.stats.worker_count,
                    state.stats.active_workers,
                    state.backlog(),
                )),
            ])
            .block(Block::default().title("Pipeline ETL").borders(Borders::ALL))
            .wrap(Wrap { trim: true });
            frame.render_widget(header, layout[0]);

            let progress = state.progress_ratio();
            let progress_label = if state.stats.discovered_files == 0 {
                "descobrindo arquivos".to_string()
            } else {
                format!(
                    "{}/{} processados",
                    state.stats.processed_files(),
                    state.stats.discovered_files
                )
            };

            let gauge = Gauge::default()
                .block(Block::default().title("Progresso").borders(Borders::ALL))
                .gauge_style(Style::default().fg(Color::Cyan))
                .label(progress_label)
                .ratio(progress);
            frame.render_widget(gauge, layout[1]);

            let middle = Layout::default()
                .direction(Direction::Horizontal)
                .constraints([Constraint::Percentage(58), Constraint::Percentage(42)])
                .split(layout[2]);

            let rows = state
                .visible_results()
                .iter()
                .map(|result| {
                    let status = if result.error.is_some() { "erro" } else { "ok" };
                    let pages = result
                        .page_count
                        .map(|value| value.to_string())
                        .unwrap_or_else(|| "-".to_string());
                    let name = result
                        .path
                        .file_name()
                        .and_then(|name| name.to_str())
                        .unwrap_or("<sem nome>");

                    Row::new(vec![
                        Cell::from(name.to_string()),
                        Cell::from(status.to_string()),
                        Cell::from(pages),
                        Cell::from(format!("{} ms", result.duration.as_millis())),
                        Cell::from(format!("w{}", result.worker_id)),
                    ])
                })
                .collect::<Vec<_>>();

            let table = Table::new(
                rows,
                [
                    Constraint::Percentage(42),
                    Constraint::Length(7),
                    Constraint::Length(8),
                    Constraint::Length(10),
                    Constraint::Length(6),
                ],
            )
            .header(Row::new(vec!["Arquivo", "Status", "Paginas", "Duracao", "Worker"]))
            .block(Block::default().title("Resultados Recentes").borders(Borders::ALL));
            frame.render_widget(table, middle[0]);

            let metrics = Paragraph::new(vec![
                Line::from(format!("Descobertos: {}", state.stats.discovered_files)),
                Line::from(format!("Sucesso: {}", state.stats.successful_files)),
                Line::from(format!("Falhas: {}", state.stats.failed_files)),
                Line::from(format!("Paginas: {}", state.stats.total_pages)),
                Line::from(format!("Arquivos/s: {:.2}", state.stats.files_per_second())),
                Line::from(format!("Paginas/s: {:.2}", state.stats.pages_per_second())),
                Line::from(format!("Tempo medio/PDF: {:.1} ms", state.stats.avg_duration_ms())),
                Line::from(format!("Mais lento: {} ms", state.stats.slowest_ms())),
            ])
            .block(Block::default().title("Dashboard Operacional").borders(Borders::ALL));
            frame.render_widget(metrics, middle[1]);

            let error_lines = if state.recent_errors.is_empty() {
                vec![Line::from("Sem erros recentes")]
            } else {
                state
                    .recent_errors
                    .iter()
                    .map(|line| Line::from(line.clone()))
                    .collect()
            };
            let errors = Paragraph::new(error_lines)
                .block(Block::default().title("Erros Recentes").borders(Borders::ALL))
                .wrap(Wrap { trim: true });
            frame.render_widget(errors, layout[3]);
        })?;

        Ok(())
    }

    fn restore(&mut self) -> Result<(), AppError> {
        disable_raw_mode()?;
        execute!(self.terminal.backend_mut(), LeaveAlternateScreen)?;
        self.terminal.show_cursor()?;
        Ok(())
    }
}

impl Drop for TuiSession {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let _ = execute!(self.terminal.backend_mut(), LeaveAlternateScreen);
        let _ = self.terminal.show_cursor();
    }
}

#[derive(Debug)]
enum PipelineEvent {
    FileDiscovered(PathBuf),
    FileStarted(PathBuf),
    FileCompleted(FileResult),
    ScanError(String),
    ScanCompleted,
}

#[derive(Clone, Debug)]
struct FileResult {
    path: PathBuf,
    file_size_bytes: Option<u64>,
    page_count: Option<u32>,
    duration: Duration,
    worker_id: usize,
    error: Option<String>,
}

#[derive(Debug)]
struct AppState {
    target_dir: PathBuf,
    stats: Stats,
    recent_results: VecDeque<FileResult>,
    recent_errors: VecDeque<String>,
    scan_finished: bool,
    finished: bool,
    status_message: String,
    results_scroll: usize,
}

impl AppState {
    fn new(target_dir: PathBuf, worker_count: usize) -> Self {
        Self {
            target_dir,
            stats: Stats::new(worker_count),
            recent_results: VecDeque::with_capacity(RECENT_RESULTS_LIMIT),
            recent_errors: VecDeque::with_capacity(RECENT_ERRORS_LIMIT),
            scan_finished: false,
            finished: false,
            status_message: "Descobrindo arquivos".to_string(),
            results_scroll: 0,
        }
    }

    fn apply(&mut self, event: PipelineEvent) {
        match event {
            PipelineEvent::FileDiscovered(path) => {
                self.stats.discovered_files += 1;
                self.status_message = format!("Descoberto: {}", short_name(&path));
            }
            PipelineEvent::FileStarted(path) => {
                self.stats.active_workers += 1;
                self.status_message = format!("Processando: {}", short_name(&path));
            }
            PipelineEvent::FileCompleted(result) => {
                self.stats.active_workers = self.stats.active_workers.saturating_sub(1);
                self.stats.total_duration += result.duration;
                self.stats.slowest_duration = self.stats.slowest_duration.max(result.duration);

                if let Some(page_count) = result.page_count {
                    self.stats.successful_files += 1;
                    self.stats.total_pages += u64::from(page_count);
                } else {
                    self.stats.failed_files += 1;
                }

                if let Some(size) = result.file_size_bytes {
                    self.stats.total_bytes += size;
                }

                if let Some(err) = &result.error {
                    self.push_error(format!("{}: {}", short_name(&result.path), err));
                }

                self.push_result(result.clone());
                self.status_message = format!("Concluido: {}", short_name(&result.path));

                if self.scan_finished && self.stats.active_workers == 0 {
                    self.finished = true;
                }
            }
            PipelineEvent::ScanError(message) => {
                self.push_error(message);
            }
            PipelineEvent::ScanCompleted => {
                self.scan_finished = true;
                self.status_message = "Scan finalizado; aguardando workers".to_string();
                if self.stats.active_workers == 0 {
                    self.finished = true;
                }
            }
        }
    }

    fn push_result(&mut self, result: FileResult) {
        self.recent_results.push_front(result);
        while self.recent_results.len() > RECENT_RESULTS_LIMIT {
            self.recent_results.pop_back();
        }
        self.results_scroll = self.results_scroll.min(self.recent_results.len().saturating_sub(1));
    }

    fn push_error(&mut self, message: String) {
        self.recent_errors.push_front(message);
        while self.recent_errors.len() > RECENT_ERRORS_LIMIT {
            self.recent_errors.pop_back();
        }
    }

    fn progress_ratio(&self) -> f64 {
        if self.stats.discovered_files == 0 {
            0.0
        } else {
            self.stats.processed_files() as f64 / self.stats.discovered_files as f64
        }
    }

    fn backlog(&self) -> usize {
        self.stats
            .discovered_files
            .saturating_sub(self.stats.processed_files())
            .try_into()
            .unwrap_or(usize::MAX)
    }

    fn visible_results(&self) -> Vec<FileResult> {
        self.recent_results.iter().cloned().collect()
    }

    fn scroll_results(&mut self, delta: isize) {
        if self.recent_results.is_empty() {
            self.results_scroll = 0;
            return;
        }

        let max_index = self.recent_results.len().saturating_sub(1) as isize;
        let next = (self.results_scroll as isize + delta).clamp(0, max_index);
        self.results_scroll = next as usize;
    }
}

#[derive(Debug)]
struct Stats {
    worker_count: usize,
    discovered_files: u64,
    successful_files: u64,
    failed_files: u64,
    total_pages: u64,
    total_bytes: u64,
    active_workers: u64,
    started_at: Instant,
    total_duration: Duration,
    slowest_duration: Duration,
}

impl Stats {
    fn new(worker_count: usize) -> Self {
        Self {
            worker_count,
            discovered_files: 0,
            successful_files: 0,
            failed_files: 0,
            total_pages: 0,
            total_bytes: 0,
            active_workers: 0,
            started_at: Instant::now(),
            total_duration: Duration::ZERO,
            slowest_duration: Duration::ZERO,
        }
    }

    fn processed_files(&self) -> u64 {
        self.successful_files + self.failed_files
    }

    fn elapsed(&self) -> Duration {
        self.started_at.elapsed()
    }

    fn files_per_second(&self) -> f64 {
        let secs = self.elapsed().as_secs_f64();
        if secs == 0.0 {
            0.0
        } else {
            self.processed_files() as f64 / secs
        }
    }

    fn pages_per_second(&self) -> f64 {
        let secs = self.elapsed().as_secs_f64();
        if secs == 0.0 {
            0.0
        } else {
            self.total_pages as f64 / secs
        }
    }

    fn avg_duration_ms(&self) -> f64 {
        let processed = self.processed_files();
        if processed == 0 {
            0.0
        } else {
            self.total_duration.as_secs_f64() * 1000.0 / processed as f64
        }
    }

    fn slowest_ms(&self) -> u128 {
        self.slowest_duration.as_millis()
    }
}

fn short_name(path: &Path) -> String {
    path.file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("<sem nome>")
        .to_string()
}

fn count_pdf_pages(path: &Path) -> Result<u32, lopdf::Error> {
    let doc = lopdf::Document::load(path)?;
    Ok(doc.get_pages().len() as u32)
}
