use log::{info, warn, error, debug, trace};
use std::env;
use std::path::Path;
use walkdir::WalkDir;
use env_logger::Builder;
use log::LevelFilter;

fn main() {
    let mut builder = Builder::from_default_env();
    
    if env::var("RUST_LOG").is_err() {
        builder.filter_level(LevelFilter::Debug);
    }
    
    builder.init();

    info!("Iniciando o Paginator...");

    let args: Vec<String> = env::args().collect();
    let target_dir = if args.len() > 1 {
        &args[1]
    } else {
        "."
    };

    info!("Varrendo o diretório: '{}'", target_dir);

    let mut total_files = 0;
    let mut total_pages = 0;
    let mut error_count = 0;

    for entry in WalkDir::new(target_dir).into_iter().filter_map(|e| e.ok()) {
        let path = entry.path();
        
        if path.is_file() && path.extension().map_or(false, |ext| ext.eq_ignore_ascii_case("pdf")) {
            total_files += 1;
            
            debug!("Tentando abrir e parsear o arquivo: {:?}", path);

            match count_pdf_pages(path) {
                Ok(pages) => {
                    info!("📄 PDF Encontrado: {:?} | Páginas: {}", path.file_name().unwrap_or_default(), pages);
                    total_pages += pages;
                }
                Err(e) => {
                    error_count += 1;
                    error!("❌ Falha crítica ao ler o PDF {:?}: {}", path, e);
                }
            }
        } else {
            trace!("Ignorado pelo filtro de PDFs: {:?}", path);
        }
    }

    info!("--------------------------------------------------");
    info!("Varredura concluída!");
    info!("Total de PDFs processados com sucesso: {}", total_files - error_count);
    info!("Total de páginas contadas: {}", total_pages);
    if error_count > 0 {
        warn!("Total de arquivos com erro de leitura: {}", error_count);
    }
    info!("--------------------------------------------------");
}

fn count_pdf_pages(path: &Path) -> Result<u32, lopdf::Error> {
    let doc = lopdf::Document::load(path)?;
    let pages = doc.get_pages();
    Ok(pages.len() as u32)
}