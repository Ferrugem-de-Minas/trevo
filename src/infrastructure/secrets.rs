//! Passwords that can be in a file without being readable: `enc:` plus a nonce
//! and the text, encrypted with AES-256-GCM. The key comes from TREVO_KEY, or
//! is made once for this user and kept outside the configuration.

use std::path::PathBuf;

use base64::prelude::{Engine, BASE64_STANDARD};
use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM, NONCE_LEN};
use ring::rand::{SecureRandom, SystemRandom};
use ring::{digest, pbkdf2};

const PREFIX: &str = "enc:";
/// What OWASP recommends for PBKDF2 with SHA-256.
const ROUNDS: u32 = 600_000;

/// The text as it is, or decrypted if it starts with `enc:`.
pub fn reveal(text: &str) -> Result<String, String> {
    match text.strip_prefix(PREFIX) {
        Some(encoded) => open(encoded, &key(false)?),
        None => Ok(text.to_string()),
    }
}

/// Encrypts with the key of this user, which is created if there is none.
pub fn hide(text: &str) -> Result<String, String> {
    seal(text, &key(true)?)
}

fn seal(text: &str, key: &[u8; 32]) -> Result<String, String> {
    let mut nonce = [0; NONCE_LEN];
    SystemRandom::new().fill(&mut nonce).map_err(|_| "no source of random numbers")?;
    let mut data = text.as_bytes().to_vec();
    let sealed = cipher(key).seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Aad::empty(), &mut data);
    sealed.map_err(|_| "can't encrypt")?;
    Ok(format!("{PREFIX}{}", BASE64_STANDARD.encode([&nonce[..], &data].concat())))
}

fn open(encoded: &str, key: &[u8; 32]) -> Result<String, String> {
    let bad = "this encrypted password was changed, or was made with another key";
    let mut data = BASE64_STANDARD.decode(encoded).map_err(|_| bad)?;
    if data.len() < NONCE_LEN {
        return Err(bad.into());
    }
    let mut text = data.split_off(NONCE_LEN);
    let nonce = Nonce::try_assume_unique_for_key(&data).map_err(|_| bad)?;
    let text = cipher(key).open_in_place(nonce, Aad::empty(), &mut text).map_err(|_| bad)?;
    String::from_utf8(text.to_vec()).map_err(|_| bad.into())
}

fn cipher(key: &[u8; 32]) -> LessSafeKey {
    LessSafeKey::new(UnboundKey::new(&AES_256_GCM, key).expect("32 bytes"))
}

fn key(create: bool) -> Result<[u8; 32], String> {
    if let Some(phrase) = std::env::var("TREVO_KEY").ok().filter(|k| !k.is_empty()) {
        let mut key = [0; 32];
        // A fixed salt: the same phrase has to give the same key in another computer.
        let salt = digest::digest(&digest::SHA256, b"trevo configuration");
        pbkdf2::derive(pbkdf2::PBKDF2_HMAC_SHA256, ROUNDS.try_into().unwrap(), salt.as_ref(), phrase.as_bytes(), &mut key);
        return Ok(key);
    }
    let path = path()?;
    match std::fs::read_to_string(&path) {
        Ok(text) => BASE64_STANDARD
            .decode(text.trim())
            .ok()
            .and_then(|k| k.try_into().ok())
            .ok_or_else(|| format!("{} is damaged", path.display())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && create => {
            let mut key = [0; 32];
            SystemRandom::new().fill(&mut key).map_err(|_| "no source of random numbers")?;
            save(&path, &BASE64_STANDARD.encode(key)).map_err(|e| format!("can't write {}: {e}", path.display()))?;
            Ok(key)
        }
        Err(e) => Err(format!("can't read the key of the encrypted passwords in {}: {e}; or set TREVO_KEY", path.display())),
    }
}

fn save(path: &std::path::Path, text: &str) -> std::io::Result<()> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    std::io::Write::write_all(&mut options.open(path)?, text.as_bytes())
}

/// Where Trevo keeps what belongs to this user.
pub fn folder() -> Option<PathBuf> {
    let set = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty()).map(PathBuf::from);
    let dir = if cfg!(windows) { set("APPDATA") } else { set("XDG_CONFIG_HOME").or_else(|| Some(set("HOME")?.join(".config"))) };
    Some(dir?.join("trevo"))
}

fn path() -> Result<PathBuf, String> {
    Ok(folder().ok_or("can't find the home directory; set TREVO_KEY")?.join("key"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn there_and_back() {
        let sealed = seal("çenha", &[7; 32]).unwrap();
        assert!(sealed.starts_with("enc:") && sealed != seal("çenha", &[7; 32]).unwrap());
        assert_eq!(open(&sealed[4..], &[7; 32]).unwrap(), "çenha");
        assert!(open(&sealed[4..], &[8; 32]).unwrap_err().contains("another key"));
        assert!(open("AAAA", &[7; 32]).is_err() && open("?", &[7; 32]).is_err());
        assert_eq!(reveal("plain").unwrap(), "plain");
    }
}
