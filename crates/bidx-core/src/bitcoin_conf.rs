//! Bitcoin Core `bitcoin.conf` parser and smart parameter / `.cookie` discovery.
//!
//! Parses standard Bitcoin Core `key=value` configuration files (including
//! `[main]`, `[test]`, `[testnet4]`, `[signet]`, `[regtest]` sections and
//! `includeconf=<path>` directives) so `bidx` subcommands can automatically
//! discover `datadir`, `blocksdir`, RPC URL/port/auth, `.cookie` location,
//! network selection, and `zmqpubhashblock` without redundant CLI flags.

use crate::disk::Network;
use rustc_hash::FxHashMap;
use std::path::{Path, PathBuf};

/// Default RPC port for a given Bitcoin [`Network`].
pub const fn default_rpc_port(network: Network) -> u16 {
    match network {
        Network::Mainnet => 8332,
        Network::Testnet3 => 18332,
        Network::Testnet4 => 48332,
        Network::Signet => 38332,
        Network::Regtest => 18443,
    }
}

/// Network-specific subdirectory under `datadir` used by Bitcoin Core for
/// `.cookie`, `blocks/`, and `chainstate/` (empty on mainnet).
pub const fn network_subdir(network: Network) -> &'static str {
    match network {
        Network::Mainnet => "",
        Network::Testnet3 => "testnet3",
        Network::Testnet4 => "testnet4",
        Network::Signet => "signet",
        Network::Regtest => "regtest",
    }
}

/// Section header name in `bitcoin.conf` corresponding to `network`.
const fn conf_section_name(network: Network) -> &'static str {
    match network {
        Network::Mainnet => "main",
        Network::Testnet3 => "test",
        Network::Testnet4 => "testnet4",
        Network::Signet => "signet",
        Network::Regtest => "regtest",
    }
}

fn parse_section_header(name: &str) -> Option<&'static str> {
    match name.trim().to_ascii_lowercase().as_str() {
        "main" | "mainnet" => Some("main"),
        "test" | "testnet" | "testnet3" => Some("test"),
        "testnet4" => Some("testnet4"),
        "signet" => Some("signet"),
        "regtest" => Some("regtest"),
        _ => None,
    }
}

fn parse_bool(val: &str) -> Option<bool> {
    match val.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" => Some(true),
        "0" | "false" | "no" => Some(false),
        _ => None,
    }
}

/// Expand leading `~/` against `home_dir` when present.
pub fn expand_tilde(raw: &str, home_dir: Option<&Path>) -> PathBuf {
    if raw == "~" {
        if let Some(h) = home_dir {
            return h.to_path_buf();
        }
    } else if let Some(rest) = raw.strip_prefix("~/") {
        if let Some(h) = home_dir {
            return h.join(rest);
        }
    }
    PathBuf::from(raw)
}

/// Default Bitcoin Core data directory (`~/.bitcoin` on Linux,
/// `~/Library/Application Support/Bitcoin` on macOS).
pub fn default_bitcoin_datadir() -> Option<PathBuf> {
    let home = std::env::var_os("HOME").map(PathBuf::from)?;
    default_bitcoin_datadir_for_home(&home)
}

/// Pure helper computing the platform default Bitcoin Core data directory from `home`.
pub fn default_bitcoin_datadir_for_home(home: &Path) -> Option<PathBuf> {
    if home.as_os_str().is_empty() {
        return None;
    }
    #[cfg(target_os = "macos")]
    {
        Some(home.join("Library/Application Support/Bitcoin"))
    }
    #[cfg(not(target_os = "macos"))]
    {
        Some(home.join(".bitcoin"))
    }
}

/// Default `bitcoin.conf` path (`<default_datadir>/bitcoin.conf`).
pub fn default_bitcoin_conf_path() -> Option<PathBuf> {
    default_bitcoin_datadir().map(|d| d.join("bitcoin.conf"))
}

/// Parsed representation of a `bitcoin.conf` file (plus any `includeconf`
/// files up to bounded recursion depth).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BitcoinCoreConf {
    /// Unscoped top-level key -> list of values in appearance order.
    global: FxHashMap<String, Vec<String>>,
    /// Section (`"main"`, `"test"`, `"testnet4"`, `"signet"`, `"regtest"`) -> key -> values.
    sections: FxHashMap<&'static str, FxHashMap<String, Vec<String>>>,
}

/// Resolved effective Bitcoin Core parameters for a target network.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedBitcoinParams {
    pub network: Network,
    /// Base `datadir` (without network subdirectory).
    pub datadir: PathBuf,
    /// Network-adjusted data directory (`<datadir>` on mainnet,
    /// `<datadir>/<network_subdir>` otherwise).
    pub net_datadir: PathBuf,
    /// Effective blocks directory (`<blocksdir>[/<network_subdir>]/blocks` or
    /// `<net_datadir>/blocks`).
    pub blocks_dir: PathBuf,
    /// Expected `.cookie` path (`rpccookiefile` if set, else `<net_datadir>/.cookie`).
    pub cookie_path: PathBuf,
    /// Effective RPC URL (`http://<rpcbind|rpcconnect|127.0.0.1>:<rpcport>`).
    pub rpc_url: String,
    pub rpc_user: Option<String>,
    pub rpc_password: Option<String>,
    /// Configured `zmqpubhashblock` endpoint, if present.
    pub zmq_hashblock: Option<String>,
}

const MAX_INCLUDE_DEPTH: usize = 4;

impl BitcoinCoreConf {
    /// Parse `bitcoin.conf` text in memory (no `includeconf` filesystem access).
    pub fn parse_str(input: &str) -> Self {
        let mut out = Self::default();
        out.parse_into(input, None, 0);
        out
    }

    /// Load and parse a `bitcoin.conf` file from disk, resolving relative
    /// `includeconf` paths against the parent directory of `path`.
    pub fn from_file(path: &Path) -> std::io::Result<Self> {
        let text = std::fs::read_to_string(path)?;
        let mut out = Self::default();
        out.parse_into(&text, path.parent(), 0);
        Ok(out)
    }

    /// Try to load `explicit_conf` if given, else `<default_datadir>/bitcoin.conf`
    /// if it exists on disk, else return an empty `BitcoinCoreConf`.
    pub fn load_or_default(
        explicit_conf: Option<&Path>,
        default_datadir: Option<&Path>,
    ) -> std::io::Result<Self> {
        if let Some(p) = explicit_conf {
            return Self::from_file(p);
        }
        if let Some(dir) = default_datadir {
            let candidate = dir.join("bitcoin.conf");
            if candidate.is_file() {
                return Self::from_file(&candidate);
            }
        }
        Ok(Self::default())
    }

    fn parse_into(&mut self, input: &str, base_dir: Option<&Path>, depth: usize) {
        let mut current_section: Option<&'static str> = None;
        let mut unknown_section = false;

        for raw_line in input.lines() {
            let line = strip_comment_and_trim(raw_line);
            if line.is_empty() {
                continue;
            }
            if let Some(sec_inner) = line.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
                match parse_section_header(sec_inner) {
                    Some(sec) => {
                        current_section = Some(sec);
                        unknown_section = false;
                    }
                    None => {
                        current_section = None;
                        unknown_section = true;
                    }
                }
                continue;
            }
            if unknown_section {
                continue;
            }

            let Some((raw_key, raw_val)) = line.split_once('=') else {
                continue;
            };
            let mut key = raw_key.trim().to_ascii_lowercase();
            let val = unquote(raw_val.trim());

            // Bitcoin Core allows `main.rpcport=8332`, `test.datadir=...`, etc.
            let mut target_section = current_section;
            if let Some((prefix, rest)) = key.split_once('.') {
                if let Some(sec) = parse_section_header(prefix) {
                    target_section = Some(sec);
                    key = rest.trim().to_string();
                }
            }

            if key == "includeconf" && depth < MAX_INCLUDE_DEPTH {
                if let Some(dir) = base_dir {
                    let inc_path = if Path::new(&val).is_absolute() {
                        PathBuf::from(&val)
                    } else {
                        dir.join(&val)
                    };
                    if let Ok(inc_text) = std::fs::read_to_string(&inc_path) {
                        self.parse_into(&inc_text, inc_path.parent().or(Some(dir)), depth + 1);
                    }
                }
                continue;
            }

            match target_section {
                Some(sec) => {
                    self.sections
                        .entry(sec)
                        .or_default()
                        .entry(key)
                        .or_default()
                        .push(val);
                }
                None => {
                    self.global.entry(key).or_default().push(val);
                }
            }
        }
    }

    /// Look up the last value set for `key`, preferring `[<network>]` over
    /// top-level global settings (matching Bitcoin Core option precedence).
    pub fn get(&self, network: Network, key: &str) -> Option<&str> {
        let sec = conf_section_name(network);
        if let Some(v) = self
            .sections
            .get(sec)
            .and_then(|m| m.get(key))
            .and_then(|vals| vals.last())
        {
            return Some(v.as_str());
        }
        self.global
            .get(key)
            .and_then(|vals| vals.last())
            .map(String::as_str)
    }

    /// Look up a top-level (global) setting only. Useful for keys that Bitcoin
    /// Core only honors at top level (`datadir`, `blocksdir`, `chain`, `testnet`,
    /// `regtest`, `signet`, `testnet4`), while falling back to any section if
    /// an operator placed `datadir` inside `[main]` etc.
    pub fn get_global_or_net(&self, network: Network, key: &str) -> Option<&str> {
        self.global
            .get(key)
            .and_then(|vals| vals.last())
            .map(String::as_str)
            .or_else(|| self.get(network, key))
    }

    /// Determine the active [`Network`] selected by `bitcoin.conf` (`chain=`,
    /// `regtest=1`, `signet=1`, `testnet4=1`, `testnet=1`), defaulting to
    /// [`Network::Mainnet`].
    pub fn configured_network(&self) -> Network {
        if let Some(chain) = self
            .global
            .get("chain")
            .and_then(|v| v.last())
            .map(String::as_str)
        {
            if let Some(net) = Network::from_rpc_chain_name(&chain.to_ascii_lowercase()) {
                return net;
            }
            if chain.eq_ignore_ascii_case("mainnet") {
                return Network::Mainnet;
            }
            if chain.eq_ignore_ascii_case("testnet") || chain.eq_ignore_ascii_case("testnet3") {
                return Network::Testnet3;
            }
        }
        for (flag, net) in [
            ("regtest", Network::Regtest),
            ("signet", Network::Signet),
            ("testnet4", Network::Testnet4),
            ("testnet", Network::Testnet3),
        ] {
            if self
                .global
                .get(flag)
                .and_then(|v| v.last())
                .and_then(|v| parse_bool(v))
                == Some(true)
            {
                return net;
            }
        }
        Network::Mainnet
    }

    /// Resolve all effective paths and connection parameters for `network_override`
    /// (or `self.configured_network()` when `None`), using `fallback_datadir`
    /// when `datadir` is not set in `bitcoin.conf`.
    pub fn resolve(
        &self,
        network_override: Option<Network>,
        fallback_datadir: &Path,
        home_dir: Option<&Path>,
    ) -> ResolvedBitcoinParams {
        let network = network_override.unwrap_or_else(|| self.configured_network());
        let datadir = self
            .get_global_or_net(network, "datadir")
            .map(|raw| expand_tilde(raw, home_dir))
            .unwrap_or_else(|| fallback_datadir.to_path_buf());

        let subdir = network_subdir(network);
        let net_datadir = if subdir.is_empty() {
            datadir.clone()
        } else {
            datadir.join(subdir)
        };

        let blocks_dir = match self.get_global_or_net(network, "blocksdir") {
            Some(raw) => {
                let base = expand_tilde(raw, home_dir);
                if subdir.is_empty() {
                    base.join("blocks")
                } else {
                    base.join(subdir).join("blocks")
                }
            }
            None => net_datadir.join("blocks"),
        };

        let cookie_path = match self.get(network, "rpccookiefile") {
            Some(raw) => {
                let p = expand_tilde(raw, home_dir);
                if p.is_absolute() {
                    p
                } else {
                    net_datadir.join(p)
                }
            }
            None => net_datadir.join(".cookie"),
        };

        let rpc_port = self
            .get(network, "rpcport")
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or_else(|| default_rpc_port(network));

        let rpc_host = self
            .get(network, "rpcconnect")
            .or_else(|| self.get(network, "rpcbind"))
            .map(normalize_connect_host)
            .unwrap_or_else(|| "127.0.0.1".to_string());

        let rpc_url = if rpc_host.contains(':') && !rpc_host.starts_with('[') {
            format!("http://[{rpc_host}]:{rpc_port}")
        } else {
            format!("http://{rpc_host}:{rpc_port}")
        };

        let rpc_user = self.get(network, "rpcuser").map(ToOwned::to_owned);
        let rpc_password = self.get(network, "rpcpassword").map(ToOwned::to_owned);
        let zmq_hashblock = self.get(network, "zmqpubhashblock").map(ToOwned::to_owned);

        ResolvedBitcoinParams {
            network,
            datadir,
            net_datadir,
            blocks_dir,
            cookie_path,
            rpc_url,
            rpc_user,
            rpc_password,
            zmq_hashblock,
        }
    }
}

/// Normalize a `rpcbind` / `rpcconnect` value into a dialable client host.
/// Wildcard bind addresses (`0.0.0.0`, `::`, `[::]`) map to loopback, and an
/// embedded `:port` suffix on `rpcbind=127.0.0.1:8332` is stripped so the port
/// is not duplicated.
fn normalize_connect_host(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "0.0.0.0" {
        return "127.0.0.1".to_string();
    }
    if trimmed == "::" || trimmed == "[::]" {
        return "[::1]".to_string();
    }
    if let Some(bracketed) = trimmed.strip_prefix('[') {
        if let Some((ipv6, _rest)) = bracketed.split_once(']') {
            if ipv6 == "::" {
                return "[::1]".to_string();
            }
            return format!("[{ipv6}]");
        }
    }
    // Strip `:port` from IPv4 / hostname `host:port` forms (single colon).
    if trimmed.matches(':').count() == 1 {
        if let Some((host, port)) = trimmed.rsplit_once(':') {
            if !host.is_empty() && port.chars().all(|c| c.is_ascii_digit()) {
                return if host == "0.0.0.0" {
                    "127.0.0.1".to_string()
                } else {
                    host.to_string()
                };
            }
        }
    }
    trimmed.to_string()
}

/// Strip `#` comments (outside double/single quotes) and trim whitespace.
fn strip_comment_and_trim(line: &str) -> &str {
    let mut in_single = false;
    let mut in_double = false;
    for (idx, ch) in line.char_indices() {
        match ch {
            '\'' if !in_double => in_single = !in_single,
            '"' if !in_single => in_double = !in_double,
            '#' if !in_single && !in_double => return line[..idx].trim(),
            _ => {}
        }
    }
    line.trim()
}

fn unquote(val: &str) -> String {
    if val.len() >= 2
        && ((val.starts_with('"') && val.ends_with('"'))
            || (val.starts_with('\'') && val.ends_with('\'')))
    {
        val[1..val.len() - 1].to_string()
    } else {
        val.to_string()
    }
}

/// Locate a readable Bitcoin Core `.cookie` file when explicit credentials were
/// not supplied.
///
/// Search order:
/// 1. `explicit_cookie` — if `Some`, returned verbatim (so caller surfaces an
///    actionable I/O error if the user passed a bad `--cookie` path).
/// 2. Default `.cookie` location under `default_datadir` (`~/.bitcoin/.cookie`,
///    or `~/.bitcoin/<network_subdir>/.cookie` when `network` is non-mainnet)
///    if that file exists on disk.
/// 3. Parse `bitcoin.conf` (at `explicit_conf`, or `<default_datadir>/bitcoin.conf`)
///    and check its resolved `cookie_path` (`rpccookiefile` or
///    `<datadir>[/<network_subdir>]/.cookie`). Also checks every other network
///    subdirectory under that `datadir` if `network` was not pinned and only
///    one `.cookie` exists.
pub fn discover_cookie_path(
    explicit_cookie: Option<&Path>,
    explicit_conf: Option<&Path>,
    network: Option<Network>,
    default_datadir: Option<&Path>,
    home_dir: Option<&Path>,
) -> Option<PathBuf> {
    if let Some(cp) = explicit_cookie {
        return Some(cp.to_path_buf());
    }

    // 1. If an explicit `bitcoin.conf` was passed, consult it first because the
    //    operator specifically pointed us at that node's configuration.
    if let Some(conf_path) = explicit_conf {
        if let Ok(conf) = BitcoinCoreConf::from_file(conf_path) {
            let fallback = match default_datadir {
                Some(d) => d.to_path_buf(),
                None => conf_path
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or_else(|| Path::new("."))
                    .to_path_buf(),
            };
            if let Some(found) = cookie_from_conf(&conf, network, &fallback, home_dir) {
                return Some(found);
            }
        }
    }

    // 2. Check the standard default path (`~/.bitcoin/[<net>/].cookie`).
    if let Some(def_dir) = default_datadir {
        if let Some(net) = network {
            let sub = network_subdir(net);
            let p = if sub.is_empty() {
                def_dir.join(".cookie")
            } else {
                def_dir.join(sub).join(".cookie")
            };
            if p.is_file() {
                return Some(p);
            }
        } else {
            let main_cookie = def_dir.join(".cookie");
            if main_cookie.is_file() {
                return Some(main_cookie);
            }
        }

        // 3. Not in the default path -> parse `<default_datadir>/bitcoin.conf`
        //    and inspect its `datadir` / `rpccookiefile` / network settings.
        let def_conf = def_dir.join("bitcoin.conf");
        if let Ok(conf) = BitcoinCoreConf::from_file(&def_conf) {
            if let Some(found) = cookie_from_conf(&conf, network, def_dir, home_dir) {
                return Some(found);
            }
        }

        // 4. Last resort when `network` wasn't specified: if a single non-mainnet
        //    cookie exists under `<default_datadir>/<subnet>/.cookie`, use it.
        if network.is_none() {
            if let Some(found) = single_subnet_cookie(def_dir) {
                return Some(found);
            }
        }
    }

    None
}

fn cookie_from_conf(
    conf: &BitcoinCoreConf,
    network: Option<Network>,
    fallback_datadir: &Path,
    home_dir: Option<&Path>,
) -> Option<PathBuf> {
    let resolved = conf.resolve(network, fallback_datadir, home_dir);
    if resolved.cookie_path.is_file() {
        return Some(resolved.cookie_path);
    }
    // Also check `<datadir>/.cookie` directly in case a custom `datadir` already
    // points straight at the network directory (e.g. `datadir=/mnt/btc/regtest`).
    let direct = resolved.datadir.join(".cookie");
    if direct.is_file() {
        return Some(direct);
    }
    if network.is_none() {
        if let Some(found) = single_subnet_cookie(&resolved.datadir) {
            return Some(found);
        }
    }
    None
}

fn single_subnet_cookie(datadir: &Path) -> Option<PathBuf> {
    let mut found = Vec::new();
    for net in [
        Network::Testnet3,
        Network::Testnet4,
        Network::Signet,
        Network::Regtest,
    ] {
        let p = datadir.join(network_subdir(net)).join(".cookie");
        if p.is_file() {
            found.push(p);
        }
    }
    if found.len() == 1 {
        found.pop()
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unique_tmp(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!(
            "bidx-btcconf-{}-{}-{}",
            tag,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn default_ports_subdirs_and_datadir_helpers() {
        assert_eq!(default_rpc_port(Network::Mainnet), 8332);
        assert_eq!(default_rpc_port(Network::Testnet3), 18332);
        assert_eq!(default_rpc_port(Network::Testnet4), 48332);
        assert_eq!(default_rpc_port(Network::Signet), 38332);
        assert_eq!(default_rpc_port(Network::Regtest), 18443);

        assert_eq!(network_subdir(Network::Mainnet), "");
        assert_eq!(network_subdir(Network::Testnet3), "testnet3");
        assert_eq!(network_subdir(Network::Testnet4), "testnet4");
        assert_eq!(network_subdir(Network::Signet), "signet");
        assert_eq!(network_subdir(Network::Regtest), "regtest");

        assert_eq!(default_bitcoin_datadir_for_home(Path::new("")), None);
        let h = Path::new("/home/satoshi");
        let dd = default_bitcoin_datadir_for_home(h).unwrap();
        assert!(dd.starts_with(h));

        let _ = default_bitcoin_datadir();
        let _ = default_bitcoin_conf_path();

        assert_eq!(expand_tilde("~", Some(h)), PathBuf::from("/home/satoshi"));
        assert_eq!(expand_tilde("~", None), PathBuf::from("~"));
        assert_eq!(
            expand_tilde("~/btc", Some(h)),
            PathBuf::from("/home/satoshi/btc")
        );
        assert_eq!(expand_tilde("~/btc", None), PathBuf::from("~/btc"));
        assert_eq!(expand_tilde("/var/btc", Some(h)), PathBuf::from("/var/btc"));
    }

    #[test]
    fn parse_str_handles_sections_dotted_keys_quotes_comments_and_networks() {
        let conf_txt = r#"
            # Top-level comment
            datadir = "~/bitcoin-data" # inline comment
            blocksdir = '/mnt/nvme/btc'
            rpcuser = "satoshi#1" # hash inside quotes preserved!
            rpcpassword = 'secret#pw'
            zmqpubhashblock=tcp://127.0.0.1:28332
            malformed_line_without_equals

            [unknown_section]
            rpcport = 9999

            [main]
            rpcport = 8339
            rpcbind = 0.0.0.0:8339

            [test]
            rpcport = 18339

            [testnet4]
            rpcbind = [::]

            [signet]
            rpcbind = [::1]:38332
            rpccookiefile = custom.cookie

            [regtest]
            rpcconnect = 127.0.0.1
            rpccookiefile = /tmp/abs.cookie
            unknown.dotted = val
        "#;
        let conf = BitcoinCoreConf::parse_str(conf_txt);
        assert_eq!(conf.configured_network(), Network::Mainnet);
        assert_eq!(conf.get(Network::Mainnet, "rpcuser"), Some("satoshi#1"));
        assert_eq!(conf.get(Network::Mainnet, "rpcpassword"), Some("secret#pw"));

        let home = Path::new("/home/alice");
        let fb = Path::new("/fallback");

        let main_p = conf.resolve(Some(Network::Mainnet), fb, Some(home));
        assert_eq!(main_p.datadir, PathBuf::from("/home/alice/bitcoin-data"));
        assert_eq!(main_p.net_datadir, PathBuf::from("/home/alice/bitcoin-data"));
        assert_eq!(main_p.blocks_dir, PathBuf::from("/mnt/nvme/btc/blocks"));
        assert_eq!(
            main_p.cookie_path,
            PathBuf::from("/home/alice/bitcoin-data/.cookie")
        );
        assert_eq!(main_p.rpc_url, "http://127.0.0.1:8339");
        assert_eq!(
            main_p.zmq_hashblock.as_deref(),
            Some("tcp://127.0.0.1:28332")
        );

        let signet_p = conf.resolve(Some(Network::Signet), fb, Some(home));
        assert_eq!(
            signet_p.net_datadir,
            PathBuf::from("/home/alice/bitcoin-data/signet")
        );
        assert_eq!(
            signet_p.blocks_dir,
            PathBuf::from("/mnt/nvme/btc/signet/blocks")
        );
        assert_eq!(
            signet_p.cookie_path,
            PathBuf::from("/home/alice/bitcoin-data/signet/custom.cookie")
        );
        assert_eq!(signet_p.rpc_url, "http://[::1]:38332");

        let t4_p = conf.resolve(Some(Network::Testnet4), fb, Some(home));
        assert_eq!(t4_p.rpc_url, "http://[::1]:48332");

        let reg_p = conf.resolve(Some(Network::Regtest), fb, Some(home));
        assert_eq!(reg_p.cookie_path, PathBuf::from("/tmp/abs.cookie"));
        assert_eq!(reg_p.rpc_url, "http://127.0.0.1:18443");
    }

    #[test]
    fn configured_network_and_dotted_prefixes_cover_all_variants() {
        for (txt, expected) in [
            ("chain=main", Network::Mainnet),
            ("chain=mainnet", Network::Mainnet),
            ("chain=test", Network::Testnet3),
            ("chain=testnet", Network::Testnet3),
            ("chain=testnet3", Network::Testnet3),
            ("chain=testnet4", Network::Testnet4),
            ("chain=signet", Network::Signet),
            ("chain=regtest", Network::Regtest),
            ("chain=bogus\nregtest=1", Network::Regtest),
            ("signet=true", Network::Signet),
            ("testnet4=yes", Network::Testnet4),
            ("testnet=1", Network::Testnet3),
            ("testnet=0\nregtest=false\nsignet=invalid", Network::Mainnet),
        ] {
            let c = BitcoinCoreConf::parse_str(txt);
            assert_eq!(c.configured_network(), expected, "case: {txt}");
        }

        let dotted = BitcoinCoreConf::parse_str(
            "main.rpcport=8333\ntestnet.rpcport=18333\ntestnet4.rpcport=48333\nsignet.rpcport=38333\nregtest.rpcport=18444\n::1_host=foo",
        );
        assert_eq!(dotted.get(Network::Mainnet, "rpcport"), Some("8333"));
        assert_eq!(dotted.get(Network::Testnet3, "rpcport"), Some("18333"));
        assert_eq!(dotted.get(Network::Testnet4, "rpcport"), Some("48333"));
        assert_eq!(dotted.get(Network::Signet, "rpcport"), Some("38333"));
        assert_eq!(dotted.get(Network::Regtest, "rpcport"), Some("18444"));

        // Unbracketed IPv6 host + host:port normalization edge cases.
        let ipv6_conf = BitcoinCoreConf::parse_str("rpcconnect=::1\n");
        assert_eq!(
            ipv6_conf.resolve(None, Path::new("/d"), None).rpc_url,
            "http://[::1]:8332"
        );
        assert_eq!(normalize_connect_host(""), "127.0.0.1");
        assert_eq!(normalize_connect_host("::"), "[::1]");
        assert_eq!(normalize_connect_host("[::]:8332"), "[::1]");
        assert_eq!(normalize_connect_host("192.168.1.5:8332"), "192.168.1.5");
        assert_eq!(normalize_connect_host("node.local"), "node.local");
    }

    #[test]
    fn includeconf_and_load_or_default_work_from_disk() {
        let dir = unique_tmp("inc");
        let sub = dir.join("extra.conf");
        let abs_inc = dir.join("abs.conf");
        std::fs::write(&abs_inc, "rpcpassword=from_abs\n").unwrap();
        std::fs::write(
            &sub,
            format!("rpcuser=from_inc\nincludeconf={}\n", abs_inc.display()),
        )
        .unwrap();
        let main_conf = dir.join("bitcoin.conf");
        std::fs::write(
            &main_conf,
            "includeconf=extra.conf\nincludeconf=missing.conf\n",
        )
        .unwrap();

        let loaded = BitcoinCoreConf::load_or_default(Some(&main_conf), None).unwrap();
        assert_eq!(loaded.get(Network::Mainnet, "rpcuser"), Some("from_inc"));
        assert_eq!(loaded.get(Network::Mainnet, "rpcpassword"), Some("from_abs"));

        // Auto-load from default_datadir when explicit_conf is None.
        let auto = BitcoinCoreConf::load_or_default(None, Some(&dir)).unwrap();
        assert_eq!(auto.get(Network::Mainnet, "rpcuser"), Some("from_inc"));

        // Empty default when neither explicit_conf nor default_datadir/bitcoin.conf exists.
        let empty_dir = unique_tmp("empty");
        let empty = BitcoinCoreConf::load_or_default(None, Some(&empty_dir)).unwrap();
        assert_eq!(empty, BitcoinCoreConf::default());
        assert_eq!(
            BitcoinCoreConf::load_or_default(None, None).unwrap(),
            BitcoinCoreConf::default()
        );

        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&empty_dir);
    }

    #[test]
    fn discover_cookie_path_falls_back_to_bitcoin_conf_datadir_and_subnets() {
        let def_dir = unique_tmp("def");
        let custom_data = unique_tmp("custom-data");

        // 1. Explicit cookie always wins verbatim.
        let exp = PathBuf::from("/explicit/.cookie");
        assert_eq!(
            discover_cookie_path(Some(&exp), None, None, Some(&def_dir), None),
            Some(exp)
        );

        // 2. Default mainnet cookie present -> returned directly.
        let def_cookie = def_dir.join(".cookie");
        std::fs::write(&def_cookie, "__cookie__:abc").unwrap();
        assert_eq!(
            discover_cookie_path(None, None, None, Some(&def_dir), None),
            Some(def_cookie.clone())
        );
        assert_eq!(
            discover_cookie_path(None, None, Some(Network::Mainnet), Some(&def_dir), None),
            Some(def_cookie.clone())
        );
        std::fs::remove_file(&def_cookie).unwrap();

        // 3. Default network subnet cookie present when network is specified.
        std::fs::create_dir_all(def_dir.join("signet")).unwrap();
        let def_signet_cookie = def_dir.join("signet/.cookie");
        std::fs::write(&def_signet_cookie, "__cookie__:sig").unwrap();
        assert_eq!(
            discover_cookie_path(None, None, Some(Network::Signet), Some(&def_dir), None),
            Some(def_signet_cookie.clone())
        );
        // Also discovered as the single subnet cookie when network is None!
        assert_eq!(
            discover_cookie_path(None, None, None, Some(&def_dir), None),
            Some(def_signet_cookie.clone())
        );
        std::fs::remove_file(&def_signet_cookie).unwrap();

        // 4. Not in default path -> reads `datadir` from `<default_datadir>/bitcoin.conf`!
        let custom_cookie = custom_data.join(".cookie");
        std::fs::write(&custom_cookie, "__cookie__:from_datadir").unwrap();
        std::fs::write(
            def_dir.join("bitcoin.conf"),
            format!("datadir={}\n", custom_data.display()),
        )
        .unwrap();
        assert_eq!(
            discover_cookie_path(None, None, None, Some(&def_dir), None),
            Some(custom_cookie.clone())
        );
        std::fs::remove_file(&custom_cookie).unwrap();

        // 5. Custom `datadir` with a single subnet cookie (e.g. regtest) or direct `.cookie`
        //    when `datadir` points straight at the network folder.
        std::fs::create_dir_all(custom_data.join("regtest")).unwrap();
        let reg_cookie = custom_data.join("regtest/.cookie");
        std::fs::write(&reg_cookie, "__cookie__:reg").unwrap();
        assert_eq!(
            discover_cookie_path(None, None, None, Some(&def_dir), None),
            Some(reg_cookie.clone())
        );
        // When `network = Some(Regtest)`, resolves `custom_data/regtest/.cookie`;
        // if that's absent but `custom_data/.cookie` exists (user set `datadir=/path/to/regtest`),
        // falls back to `datadir/.cookie`.
        std::fs::remove_file(&reg_cookie).unwrap();
        std::fs::write(&custom_cookie, "__cookie__:direct_net_dir").unwrap();
        assert_eq!(
            discover_cookie_path(None, None, Some(Network::Regtest), Some(&def_dir), None),
            Some(custom_cookie.clone())
        );

        // 6. Explicit `--bitcoin-conf` takes priority even without default_datadir.
        let explicit_conf = custom_data.join("my-bitcoin.conf");
        std::fs::write(
            &explicit_conf,
            format!("datadir={}\n", custom_data.display()),
        )
        .unwrap();
        assert_eq!(
            discover_cookie_path(None, Some(&explicit_conf), None, None, None),
            Some(custom_cookie.clone())
        );
        assert_eq!(
            discover_cookie_path(None, Some(&explicit_conf), None, Some(&def_dir), None),
            Some(custom_cookie.clone())
        );
        let uniq_name = format!(
            "bidx-bare-conf-{}-{}.conf",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        std::fs::write(&uniq_name, format!("datadir={}\n", custom_data.display())).unwrap();
        let bare_res =
            discover_cookie_path(None, Some(Path::new(&uniq_name)), None, None, None);
        let _ = std::fs::remove_file(&uniq_name);
        assert_eq!(bare_res, Some(custom_cookie.clone()));
        std::fs::remove_file(&custom_cookie).unwrap();

        // 7. Multiple subnet cookies with `network = None` is ambiguous -> returns None.
        std::fs::create_dir_all(def_dir.join("regtest")).unwrap();
        std::fs::write(def_dir.join("signet/.cookie"), "a").unwrap();
        std::fs::write(def_dir.join("regtest/.cookie"), "b").unwrap();
        std::fs::remove_file(def_dir.join("bitcoin.conf")).unwrap();
        assert_eq!(
            discover_cookie_path(None, None, None, Some(&def_dir), None),
            None
        );
        assert_eq!(discover_cookie_path(None, None, None, None, None), None);

        let _ = std::fs::remove_dir_all(&def_dir);
        let _ = std::fs::remove_dir_all(&custom_data);
    }
}
