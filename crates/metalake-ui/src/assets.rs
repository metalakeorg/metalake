use std::borrow::Cow;

use rust_embed::RustEmbed;

pub(crate) const INDEX: &str = "index.html";

#[derive(Debug, Clone)]
pub(crate) struct File {
    pub bytes: Cow<'static, [u8]>,
    pub media_type: Cow<'static, str>,
    pub sha256: [u8; 32],
}

pub(crate) trait Files: Send + Sync + 'static {
    fn get(&self, path: &str) -> Option<File>;

    fn built(&self) -> bool {
        self.get(INDEX).is_some()
    }
}

#[derive(RustEmbed)]
#[folder = "web/dist/"]
#[exclude = ".gitkeep"]
#[exclude = "labextension/**"]
pub(crate) struct Dist;

#[derive(RustEmbed)]
#[folder = "web/dist/labextension/"]
#[allow_missing = true]
pub(crate) struct Selector;

impl Files for Dist {
    fn get(&self, path: &str) -> Option<File> {
        let file = <Dist as RustEmbed>::get(path)?;
        Some(File {
            media_type: Cow::Owned(file.metadata.mimetype().to_owned()),
            sha256: file.metadata.sha256_hash(),
            bytes: file.data,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{Dist, Files, Selector};

    #[test]
    fn selector_apart_from_ui() {
        assert!(Dist.get("labextension/package.json").is_none());
        if let Some(package) = <Selector as rust_embed::RustEmbed>::get("package.json") {
            let package: serde_json::Value = serde_json::from_slice(&package.data).unwrap();
            assert_eq!(package["name"], crate::notebook::SELECTOR);
        }
    }
}
