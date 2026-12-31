//! Restricted connection settings shared by launcher-managed workers.

use crate::wire::{Client, TlsConfig};
use std::collections::HashMap;
use std::env;
use std::fs::OpenOptions;
use std::io::{self, Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::Path;

const MAX_CREDENTIAL_FILE_BYTES: u64 = 64 * 1024;
const MAX_NATIVE_LOGIN_BYTES: u64 = 4096;
// The wire client uses the same bound for the complete source credential row.
const MAX_DIRECT_PASSWORD_BYTES: u32 = 64 * 1024 * 1024;
pub const NATIVE_LOGIN_STDIN: &str = "LAKE_NATIVE_LOGIN_STDIN";
pub const DIRECT_PASSWORDS_STDIN: &str = "LAKE_DIRECT_PASSWORDS_STDIN";
const ALLOWED_KEYS: &[&str] = &[
    "LAKE_SOURCE_USER",
    "LAKE_SOURCE_PASSWORD",
    "LAKE_SOURCE_TLS_MODE",
    "LAKE_SOURCE_TLS_ROOT_CERT",
    "LAKE_SOURCE_TLS_SERVER_NAME",
    "LAKE_DESTINATION_USER",
    "LAKE_DESTINATION_PASSWORD",
    "LAKE_DESTINATION_TLS_MODE",
    "LAKE_DESTINATION_TLS_ROOT_CERT",
    "LAKE_DESTINATION_TLS_SERVER_NAME",
];

#[derive(Default)]
pub struct Settings {
    file_values: HashMap<String, String>,
    managed_values: HashMap<String, Option<String>>,
}

impl Settings {
    pub fn from_env() -> Result<Self, Box<dyn std::error::Error>> {
        let path = env::var_os("LAKE_CREDENTIAL_FILE");
        match env::var(NATIVE_LOGIN_STDIN).as_deref() {
            Ok("1") => {
                if env::var("LAKE_PUBLICATION_MODE").as_deref() != Ok("native")
                    || env::var("LAKE_LOAD_SOURCE_CREDENTIALS").as_deref() != Ok("1")
                    || path.is_some()
                {
                    return Err("native login pipe requires a managed native worker without a credential file".into());
                }
                Self::from_native_login(io::stdin().lock())
            }
            Err(env::VarError::NotPresent) => match path {
                Some(path) => Self::from_file(Path::new(&path)),
                None => Ok(Self::default()),
            },
            _ => Err("invalid native login pipe setting".into()),
        }
    }

    fn from_native_login(input: impl Read) -> Result<Self, Box<dyn std::error::Error>> {
        let mut bytes = Vec::new();
        input
            .take(MAX_NATIVE_LOGIN_BYTES + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() as u64 > MAX_NATIVE_LOGIN_BYTES {
            return Err("native login exceeds the credential pipe limit".into());
        }
        let mut fields = bytes.split(|&byte| byte == 0);
        let (Some(user), Some(password), Some([]), None) =
            (fields.next(), fields.next(), fields.next(), fields.next())
        else {
            return Err("invalid native login credential frame".into());
        };
        let user = std::str::from_utf8(user)?;
        let password = std::str::from_utf8(password)?;
        if user.trim().is_empty() {
            return Err("native login requires a non-empty destination user".into());
        }
        let mut settings = Self::default();
        for (key, value) in [
            ("LAKE_DESTINATION_USER", user),
            ("LAKE_DESTINATION_PASSWORD", password),
            ("LAKE_DESTINATION_TLS_MODE", "disable"),
        ] {
            settings
                .managed_values
                .insert(key.into(), Some(value.into()));
        }
        Ok(settings)
    }

    pub fn load_subscription_source_credentials(
        &mut self,
        subscription_id: i64,
        destination_address: &str,
        destination_user: &str,
        destination_database: &str,
        destination_password: Option<&str>,
        destination_tls: Option<&TlsConfig>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if env::var("LAKE_LOAD_SOURCE_CREDENTIALS").as_deref() != Ok("1") {
            return Ok(());
        }
        let mut destination = Client::connect_secure(
            destination_address,
            destination_user,
            destination_database,
            false,
            destination_password,
            destination_tls,
        )?;
        let native = env::var("LAKE_PUBLICATION_MODE").as_deref() == Ok("native");
        let rows = if native {
            let generation: i64 = env::var("LAKE_CONFIG_GENERATION")?.parse()?;
            crate::managed::native_control_query(
                &mut destination,
                &format!(
                    "SELECT * FROM lake_replication.native_source_credentials({subscription_id},{generation})"
                ),
            )?
        } else {
            destination.simple_query(&format!(
                "SELECT source_user, source_password, tls[1], tls[2], tls[3] \
                 FROM lake_replication.source_credentials({subscription_id}) \
                 CROSS JOIN (SELECT lake_replication.source_tls_settings({subscription_id}) AS tls) AS policy"
            ))?
        };
        let row = rows
            .first()
            .ok_or("subscription source credentials are unavailable")?;
        if rows.len() != 1 || row.len() != 5 {
            return Err("subscription source credentials have an invalid shape".into());
        }
        self.apply_source_tls_policy(&row[2..])?;
        if native {
            let user = row[0]
                .as_deref()
                .filter(|value| !value.is_empty())
                .ok_or("native source credentials require a source login")?;
            self.managed_values
                .insert("LAKE_SOURCE_USER".into(), Some(user.into()));
            self.managed_values
                .insert("LAKE_SOURCE_PASSWORD".into(), row[1].clone());
            return Ok(());
        }
        // Rows created before migration 0019 have no parsed source auth yet.
        // Keep their existing file-based credentials until CONNECTION is reset.
        let Some(user) = row[0].as_deref().filter(|value| !value.is_empty()) else {
            return Ok(());
        };
        self.file_values
            .insert("LAKE_SOURCE_USER".to_owned(), user.to_owned());
        if let Some(password) = &row[1] {
            self.file_values
                .insert("LAKE_SOURCE_PASSWORD".to_owned(), password.to_owned());
        }
        Ok(())
    }

    fn apply_source_tls_policy(
        &mut self,
        values: &[Option<String>],
    ) -> Result<(), Box<dyn std::error::Error>> {
        let [Some(mode), Some(root), Some(host)] = values else {
            return Err("subscription source TLS policy has an invalid shape".into());
        };
        if !matches!(mode.as_str(), "disable" | "verify-full")
            || host.is_empty()
            || (mode == "verify-full" && !Path::new(root).is_absolute())
        {
            return Err("subscription source TLS policy is invalid".into());
        }
        for (key, value) in [
            ("LAKE_SOURCE_TLS_MODE", mode),
            ("LAKE_SOURCE_TLS_ROOT_CERT", root),
            ("LAKE_SOURCE_TLS_SERVER_NAME", host),
        ] {
            self.managed_values
                .insert(key.to_owned(), Some(value.clone()));
        }
        Ok(())
    }

    fn from_file(path: &Path) -> Result<Self, Box<dyn std::error::Error>> {
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)?;
        let metadata = file.metadata()?;
        if !metadata.file_type().is_file() {
            return Err(format!(
                "credential file {} must be a regular file, not a symlink",
                path.display()
            )
            .into());
        }
        if metadata.uid() != unsafe { libc::geteuid() } {
            return Err(format!(
                "credential file {} must be owned by the worker operating-system user",
                path.display()
            )
            .into());
        }
        if metadata.permissions().mode() & 0o077 != 0 {
            return Err(format!(
                "credential file {} must not grant group or other permissions",
                path.display()
            )
            .into());
        }
        if metadata.len() > MAX_CREDENTIAL_FILE_BYTES {
            return Err(format!(
                "credential file {} exceeds {} bytes",
                path.display(),
                MAX_CREDENTIAL_FILE_BYTES
            )
            .into());
        }

        let mut contents = String::new();
        file.take(MAX_CREDENTIAL_FILE_BYTES + 1)
            .read_to_string(&mut contents)?;
        if contents.len() as u64 > MAX_CREDENTIAL_FILE_BYTES {
            return Err(format!(
                "credential file {} exceeds {} bytes",
                path.display(),
                MAX_CREDENTIAL_FILE_BYTES
            )
            .into());
        }
        let mut file_values = HashMap::new();
        for (index, raw_line) in contents.lines().enumerate() {
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let (key, raw_value) = line.split_once('=').ok_or_else(|| {
                format!(
                    "credential file {} line {} must use KEY=value",
                    path.display(),
                    index + 1
                )
            })?;
            let key = key.trim();
            if !ALLOWED_KEYS.contains(&key) {
                return Err(format!(
                    "credential file {} line {} contains unsupported key {}",
                    path.display(),
                    index + 1,
                    key
                )
                .into());
            }
            if file_values
                .insert(key.to_owned(), raw_value.to_owned())
                .is_some()
            {
                return Err(format!(
                    "credential file {} contains duplicate key {}",
                    path.display(),
                    key
                )
                .into());
            }
        }
        Ok(Self {
            file_values,
            managed_values: HashMap::new(),
        })
    }

    pub fn optional(&self, name: &str) -> Option<String> {
        match self.managed_values.get(name) {
            Some(value) => value.clone(),
            None => env::var(name)
                .ok()
                .or_else(|| self.file_values.get(name).cloned()),
        }
    }

    pub fn value(&self, name: &str, default: &str) -> String {
        self.optional(name).unwrap_or_else(|| default.to_owned())
    }

    /// Managed workers must never inherit the standalone CLI's legacy login.
    /// The launcher supplies a native pipe login or a journal credential-file path.
    pub fn destination_user(&self) -> Result<String, Box<dyn std::error::Error>> {
        if env::var("LAKE_LOAD_SOURCE_CREDENTIALS").as_deref() == Ok("1") {
            return self
                .optional("LAKE_DESTINATION_USER")
                .filter(|user| !user.trim().is_empty())
                .ok_or_else(|| {
                    "managed workers require a non-empty LAKE_DESTINATION_USER in their credential file"
                        .into()
                });
        }
        Ok(self.value(
            "LAKE_DESTINATION_USER",
            &env::var("LAKE_USER").unwrap_or_else(|_| "postgres".to_owned()),
        ))
    }

    pub fn required(&self, name: &str) -> Result<String, Box<dyn std::error::Error>> {
        self.optional(name)
            .ok_or_else(|| format!("required connection setting {name} is not set").into())
    }
}

pub struct DirectPasswords {
    pub destination: Option<String>,
    pub source: Option<String>,
}

impl DirectPasswords {
    pub fn from_env() -> Result<Self, Box<dyn std::error::Error>> {
        let native = env::var("LAKE_PUBLICATION_MODE").as_deref() == Ok("native");
        let managed = native && env::var("LAKE_LOAD_SOURCE_CREDENTIALS").as_deref() == Ok("1");
        match env::var(DIRECT_PASSWORDS_STDIN).as_deref() {
            Ok("1") if native => Self::read(io::stdin().lock()),
            Err(env::VarError::NotPresent) if !managed => Ok(Self {
                destination: env::var("LAKE_DIRECT_PASSWORD").ok(),
                source: env::var("LAKE_DIRECT_SOURCE_PASSWORD").ok(),
            }),
            _ => Err("managed native worker requires a valid password pipe setting".into()),
        }
    }

    // Two big-endian lengths and their UTF-8 contents. A reserved length
    // distinguishes an absent password from a present empty password.
    pub fn write(
        mut output: impl Write,
        destination: Option<&str>,
        source: Option<&str>,
    ) -> io::Result<()> {
        for password in [destination, source] {
            if let Some(password) = password {
                let length = u32::try_from(password.len())
                    .ok()
                    .filter(|length| *length <= MAX_DIRECT_PASSWORD_BYTES)
                    .ok_or_else(|| {
                        io::Error::other("direct password exceeds the credential pipe limit")
                    })?;
                output.write_all(&length.to_be_bytes())?;
                output.write_all(password.as_bytes())?;
            } else {
                output.write_all(&u32::MAX.to_be_bytes())?;
            }
        }
        Ok(())
    }

    fn read(mut input: impl Read) -> Result<Self, Box<dyn std::error::Error>> {
        fn read_password(input: &mut impl Read) -> io::Result<Option<String>> {
            let mut header = [0; 4];
            input.read_exact(&mut header)?;
            let length = u32::from_be_bytes(header);
            if length == u32::MAX {
                return Ok(None);
            }
            if length > MAX_DIRECT_PASSWORD_BYTES {
                return Err(io::Error::other(
                    "direct password exceeds the credential pipe limit",
                ));
            }
            let mut bytes = vec![0; length as usize];
            input.read_exact(&mut bytes)?;
            let password = String::from_utf8(bytes)
                .map_err(|_| io::Error::other("direct password pipe contains invalid UTF-8"))?;
            Ok(Some(password))
        }

        let destination = read_password(&mut input)?;
        let source = read_password(&mut input)?;
        match input.read_exact(&mut [0]) {
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(Self {
                destination,
                source,
            }),
            Ok(()) => Err("direct password pipe contains trailing bytes".into()),
            Err(error) => Err(error.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    static NEXT_FILE_ID: AtomicU64 = AtomicU64::new(0);

    #[test]
    fn reads_native_login_and_disables_destination_tls() {
        let credentials =
            Settings::from_native_login("local worker\0páss\nword\0".as_bytes()).unwrap();
        assert_eq!(
            credentials.optional("LAKE_DESTINATION_USER").as_deref(),
            Some("local worker")
        );
        assert_eq!(
            credentials.optional("LAKE_DESTINATION_PASSWORD").as_deref(),
            Some("páss\nword")
        );
        assert_eq!(
            credentials.optional("LAKE_DESTINATION_TLS_MODE").as_deref(),
            Some("disable")
        );

        let credentials = Settings::from_native_login(&b"worker\0\0"[..]).unwrap();
        assert_eq!(
            credentials.optional("LAKE_DESTINATION_PASSWORD").as_deref(),
            Some("")
        );
    }

    #[test]
    fn rejects_malformed_native_login_frames() {
        for bytes in [
            &b""[..],
            b"worker\0",
            b"worker\0password",
            b"worker\0password\0trailing",
            b"worker\0password\0\0",
            b"\0password\0",
            b" \t\0password\0",
            b"worker\0\xff\0",
            b"\xff\0password\0",
        ] {
            assert!(Settings::from_native_login(bytes).is_err());
        }
        let mut bytes = b"worker\0".to_vec();
        bytes.resize(MAX_NATIVE_LOGIN_BYTES as usize - 1, b'p');
        bytes.push(0);
        assert!(Settings::from_native_login(&bytes[..]).is_ok());
        bytes.insert(bytes.len() - 1, b'p');
        assert!(Settings::from_native_login(&bytes[..]).is_err());
    }

    #[test]
    fn direct_password_pipe_preserves_empty_and_absent_credentials() {
        for (destination, source) in [
            (None, Some("")),
            (Some(""), None),
            (Some("páss\nword"), Some("source=password")),
        ] {
            let mut frame = Vec::new();
            DirectPasswords::write(&mut frame, destination, source).unwrap();
            let passwords = DirectPasswords::read(&frame[..]).unwrap();
            assert_eq!(passwords.destination.as_deref(), destination);
            assert_eq!(passwords.source.as_deref(), source);
        }
    }

    #[test]
    fn rejects_malformed_direct_password_frames() {
        let mut frame = Vec::new();
        DirectPasswords::write(&mut frame, Some("destination"), Some("source")).unwrap();
        for length in 0..frame.len() {
            assert!(DirectPasswords::read(&frame[..length]).is_err());
        }
        frame.push(0);
        assert!(DirectPasswords::read(&frame[..]).is_err());
        let too_large = (MAX_DIRECT_PASSWORD_BYTES + 1).to_be_bytes();
        assert!(DirectPasswords::read(&too_large[..]).is_err());
        assert!(DirectPasswords::read(&b"\0\0\0\x01\xff\xff\xff\xff\xff"[..]).is_err());
    }

    #[test]
    fn absent_native_source_password_overrides_file_value() {
        let mut settings = Settings::default();
        settings
            .file_values
            .insert("LAKE_SOURCE_PASSWORD".into(), "fallback".into());
        settings
            .managed_values
            .insert("LAKE_SOURCE_PASSWORD".into(), None);
        assert!(settings.optional("LAKE_SOURCE_PASSWORD").is_none());
    }

    #[test]
    fn managed_tls_policy_overrides_conflicting_file_settings() {
        let mut settings = Settings::default();
        settings
            .file_values
            .insert("LAKE_SOURCE_TLS_MODE".into(), "disable".into());
        settings
            .file_values
            .insert("LAKE_SOURCE_TLS_ROOT_CERT".into(), "/wrong-ca".into());
        settings
            .apply_source_tls_policy(&[
                Some("verify-full".into()),
                Some("/trusted-ca".into()),
                Some("source.example".into()),
            ])
            .unwrap();
        assert_eq!(settings.value("LAKE_SOURCE_TLS_MODE", ""), "verify-full");
        assert_eq!(
            settings.value("LAKE_SOURCE_TLS_ROOT_CERT", ""),
            "/trusted-ca"
        );
        assert_eq!(
            settings.value("LAKE_SOURCE_TLS_SERVER_NAME", ""),
            "source.example"
        );
    }

    #[test]
    fn rejects_incomplete_or_downgraded_managed_tls_policy() {
        for policy in [
            vec![
                Some("prefer".into()),
                Some("/ca".into()),
                Some("host".into()),
            ],
            vec![
                Some("verify-full".into()),
                Some("relative-ca".into()),
                Some("host".into()),
            ],
            vec![Some("verify-full".into()), None, Some("host".into())],
        ] {
            assert!(
                Settings::default()
                    .apply_source_tls_policy(&policy)
                    .is_err()
            );
        }
    }

    fn credential_file(mode: u32, contents: &str) -> std::path::PathBuf {
        let path = env::temp_dir().join(format!(
            "pg-lake-credentials-{}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed)
        ));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(mode)
            .open(&path)
            .unwrap();
        file.write_all(contents.as_bytes()).unwrap();
        path
    }

    #[test]
    fn reads_only_supported_connection_settings() {
        let path = credential_file(
            0o600,
            "# worker credentials\nLAKE_SOURCE_USER=replicator\nLAKE_SOURCE_PASSWORD=a b#c\n",
        );
        let settings = Settings::from_file(&path).unwrap();
        assert_eq!(
            settings.optional("LAKE_SOURCE_USER").as_deref(),
            Some("replicator")
        );
        assert_eq!(
            settings.optional("LAKE_SOURCE_PASSWORD").as_deref(),
            Some("a b#c")
        );
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn rejects_group_readable_files_and_unknown_keys() {
        let open_path = credential_file(0o640, "LAKE_SOURCE_PASSWORD=secret\n");
        assert!(Settings::from_file(&open_path).is_err());
        fs::remove_file(open_path).unwrap();

        let unknown_path = credential_file(0o600, "LAKE_SLOT=must-not-be-overridden\n");
        assert!(Settings::from_file(&unknown_path).is_err());
        fs::remove_file(unknown_path).unwrap();
    }

    #[test]
    fn rejects_symbolic_links() {
        use std::os::unix::fs::symlink;

        let target = credential_file(0o600, "LAKE_SOURCE_PASSWORD=secret\n");
        let link = target.with_extension("link");
        symlink(&target, &link).unwrap();
        assert!(Settings::from_file(&link).is_err());
        fs::remove_file(link).unwrap();
        fs::remove_file(target).unwrap();
    }
}
