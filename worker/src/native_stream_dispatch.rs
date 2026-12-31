//! Private, owner-selected streaming dispatch. No selector is installed by default.
use super::{Client, Config, native_control_query};
use lake_replication_worker::{
    direct_spill_reservation::{
        SpillClaimState, SpillCoordinator, SpillFilesystem, SpillGenerationState, SpillLimits,
        SpillObservation, SpillOwner,
    },
    managed::{NATIVE_CONTROL_OWNER, NativeSpillControl, Rows, parse_spill_owner},
    sql::sql_literal,
};
use std::{path::PathBuf, process::Command};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

pub(super) enum Dispatch {
    Ordinary,
    Streaming(Box<Stream>),
    Retired,
}

#[derive(Debug)]
pub(super) struct Settings {
    root: PathBuf,
    registry: PathBuf,
    data: SpillFilesystem,
    index: SpillFilesystem,
    limits: SpillLimits,
    extent: u64,
    step: u64,
}

pub(super) struct Stream {
    pub settings: Settings,
    coordinator: SpillCoordinator,
    owner: SpillOwner,
    initial_charge: u64,
}

impl Stream {
    pub(super) fn sample(&self) -> Result<String> {
        let observed = self.coordinator.observe()?;
        if observed.limits != self.settings.limits {
            return Err("managed spill policy differs from registered limits".into());
        }
        Ok(sample_json(&observed, self.owner, self.initial_charge))
    }
}

// Use a single shared-lock observation for both owner and filesystem totals.
// The owner's charges are a subset of the already overflow-checked total.
fn sample_json(observed: &SpillObservation, owner: SpillOwner, initial_charge: u64) -> String {
    let mut charged = 0;
    let mut abandoned = 0;
    let mut reservations = 0;
    for claim in observed.claims.iter().filter(|c| c.owner == owner) {
        charged += claim.usage.charged_bytes;
        reservations += 1;
        if claim.state == SpillClaimState::Abandoned {
            abandoned += claim.usage.charged_bytes;
        }
    }
    format!(
        r#"{{"device":{},"charged_bytes":{charged},"abandoned_bytes":{abandoned},"reservations":{reservations},"filesystem_charged_bytes":{},"filesystem_abandoned_bytes":{},"filesystem_limit_bytes":{},"subscription_limit_bytes":{},"available_bytes":{},"available_inodes":{},"min_free_bytes":{},"extent_bytes":{initial_charge}}}"#,
        observed.filesystem.device,
        observed.total.charged_bytes,
        observed.abandoned.charged_bytes,
        observed.limits.filesystem_bytes,
        observed.limits.subscription_bytes,
        observed.available_bytes,
        observed.available_inodes,
        observed.limits.min_free_bytes
    )
}

impl Settings {
    fn parse(rows: &Rows) -> Result<Self> {
        let [row] = rows.as_slice() else {
            return Err("missing unique stream settings".into());
        };
        let [
            Some(root),
            Some(registry),
            Some(device),
            Some(inode),
            Some(reg_device),
            Some(reg_inode),
            Some(subscription_bytes),
            Some(filesystem_bytes),
            Some(min_free_bytes),
            Some(extent),
            step,
        ] = row.as_slice()
        else {
            return Err("incomplete stream settings".into());
        };
        let extent = extent.parse::<u64>()?;
        let step = match step {
            Some(step) => step.parse()?,
            None => extent.min(1 << 20),
        };
        let settings = Self {
            limits: SpillLimits {
                subscription_bytes: subscription_bytes.parse()?,
                filesystem_bytes: filesystem_bytes.parse()?,
                min_free_bytes: min_free_bytes.parse()?,
                min_free_inodes: 128,
                max_reservations: 256,
            },
            extent,
            step,
            root: root.into(),
            registry: registry.into(),
            data: SpillFilesystem {
                device: device.parse()?,
                directory_inode: inode.parse()?,
            },
            index: SpillFilesystem {
                device: reg_device.parse()?,
                directory_inode: reg_inode.parse()?,
            },
        };
        if !settings.root.is_absolute()
            || !settings.registry.is_absolute()
            || settings.index == settings.data
            || settings.root == settings.registry
            || settings.data.directory_inode == 0
            || settings.index.directory_inode == 0
        {
            return Err("invalid managed spill directory binding".into());
        }
        let limits = settings.limits;
        if !(1..=1 << 30).contains(&limits.subscription_bytes)
            || !(1..=1 << 40).contains(&limits.filesystem_bytes)
            || !(1..=1 << 40).contains(&limits.min_free_bytes)
            || !(1..=limits.subscription_bytes).contains(&settings.extent)
            || !(1..=settings.extent).contains(&settings.step)
        {
            return Err("invalid managed spill limits".into());
        }
        Ok(settings)
    }

    pub(super) fn configure(&self, command: &mut Command) {
        command
            .env("LAKE_DIRECT_STREAMING", "1")
            .env("LAKE_DIRECT_SPILL_REGISTRY", &self.registry)
            .env("LAKE_DIRECT_SPILL_DIRECTORY", &self.root)
            .env(
                "LAKE_DIRECT_SPILL_BINDING",
                format!(
                    "{}:{}:{}:{}",
                    self.data.device,
                    self.data.directory_inode,
                    self.index.device,
                    self.index.directory_inode
                ),
            )
            .env(
                "LAKE_DIRECT_SPILL_BYTES",
                self.limits.subscription_bytes.to_string(),
            )
            .env(
                "LAKE_DIRECT_FILESYSTEM_BYTES",
                self.limits.filesystem_bytes.to_string(),
            )
            .env(
                "LAKE_DIRECT_MIN_FREE_BYTES",
                self.limits.min_free_bytes.to_string(),
            )
            .env("LAKE_DIRECT_EXTENT_BYTES", self.extent.to_string())
            .env("LAKE_DIRECT_SPILL_STEP_BYTES", self.step.to_string())
            .env_remove("LAKE_DIRECT_ACTIVE_TRANSACTIONS")
            .env_remove("LAKE_DIRECT_CHUNK_BYTES")
            .env_remove("LAKE_DIRECT_EXIT_BEFORE_FEEDBACK")
            .env_remove("LAKE_DIRECT_CRASH_POINT")
            .env_remove("LAKE_DIRECT_DEBUG_STREAMING");
    }
}

pub(super) fn prepare(destination: &mut Client, config: &Config) -> Result<Dispatch> {
    let subscription = config.subscription_id;
    let generation = config.config_generation;
    let scope = format!("lake_direct_{subscription}");
    // A malformed or unauthorized selector must not silently fall back to
    // ordinary publication. The control schema was admitted by prepare_native_worker.
    let selectors = native_control_query(
        destination,
        &format!(
            "SELECT (p.proowner=n.nspowner AND p.pronargs=0 AND p.prokind='f'
            AND NOT p.proretset AND p.prorettype='pg_catalog.jsonb'::regtype
            AND n.nspowner={NATIVE_CONTROL_OWNER})::text
         FROM pg_catalog.pg_namespace n JOIN pg_catalog.pg_proc p ON p.pronamespace=n.oid
         WHERE n.nspname='{scope}' AND p.proname='stream_settings'"
        ),
    )?;
    if selectors.is_empty() {
        return Ok(Dispatch::Ordinary);
    }
    if !confirmed(&selectors) {
        return Err("invalid managed stream selector".into());
    }
    let mut rows = native_control_query(
        destination,
        &format!(
            "WITH selected AS MATERIALIZED (SELECT {scope}.stream_settings() AS v)
         SELECT v->>'root',v->>'registry',v->>'root_device',v->>'root_inode',
                v->>'registry_device',v->>'registry_inode',
                coalesce(v->'subscription_bytes','268435456'::jsonb)::text,
                coalesce(v->'filesystem_bytes','1073741824'::jsonb)::text,
                coalesce(v->'min_free_bytes','67108864'::jsonb)::text,
                coalesce(v->'extent_bytes','16777216'::jsonb)::text,
                (v->'step_bytes')::text,v::text
         FROM selected WHERE jsonb_typeof(v)='object'
           AND v - ARRAY['root','registry','root_device','root_inode','registry_device',
               'registry_inode','subscription_bytes','filesystem_bytes','min_free_bytes','extent_bytes',
               'step_bytes'] = '{{}}'::jsonb"
        ),
    )?;
    let selected = rows
        .first_mut()
        .and_then(Vec::pop)
        .flatten()
        .ok_or("missing stream selector")?;
    let settings = Settings::parse(&rows)?;
    let coordinator = SpillCoordinator::open_managed(
        &settings.registry,
        settings.index,
        &settings.root,
        settings.data,
        settings.limits,
    )?;
    let initial_charge = coordinator.extent_charge(settings.step)?;
    if initial_charge
        > settings
            .limits
            .subscription_bytes
            .min(settings.limits.filesystem_bytes)
    {
        return Err("managed spill limits cannot cover one rounded step and metadata".into());
    }
    // A dropped subscription has no successor to recover its abandoned spill.
    // Commit the owner-approved binding before a child can enroll or write.
    let pinned = native_control_query(
        destination,
        &format!(
            "SELECT lake_replication.pin_native_spill_settings({subscription},{generation},{}::jsonb)::text",
            sql_literal(&selected)
        ),
    )?;
    if !confirmed(&pinned) {
        return Err("could not pin managed spill settings".into());
    }
    let mut control = NativeSpillControl::connect(
        &config.destination_address,
        &config.destination_user,
        &config.destination_database,
        config.destination_password.as_deref(),
        None,
    )?;
    let inventory = control.current_inventory(&coordinator, subscription, generation)?;
    if inventory.generation == SpillGenerationState::Locked || inventory.live.reservations != 0 {
        return Err("managed spill generation is still active".into());
    }
    if inventory.total.reservations != 0 {
        // The child is reaped or the old supervisor has exited. Commit a
        // generation change before allowing any reclamation. A lost reply
        // is resolved by the next launch against the database generation.
        let retired = native_control_query(
            destination,
            &format!("SELECT {scope}.stream_retire({generation})::text"),
        )?;
        if !confirmed(&retired) {
            return Err("stream generation retirement refused".into());
        }
        eprintln!("native_stream_retired subscription={subscription} generation={generation}");
        return Ok(Dispatch::Retired);
    }
    let reclaimed = control.reconcile_predecessors(&coordinator, subscription, generation)?;
    if reclaimed > 0 {
        eprintln!(
            "native_stream_reclaimed subscription={subscription} generation={generation} reservations={reclaimed}"
        );
    }
    Ok(Dispatch::Streaming(Box::new(Stream {
        settings,
        coordinator,
        owner: inventory.owner,
        initial_charge,
    })))
}

// Invoked only by the launcher cleanup worker under the dropped owner's
// database row lock. This mode requires no database login or source credentials.
fn dropped_args(mut args: Vec<String>) -> Result<(SpillOwner, Settings)> {
    if args.len() != 16 {
        return Err("invalid dropped spill argument count".into());
    }
    let subscription = args[2].parse()?;
    let generation = args[4].parse()?;
    args[3] = args[3].replace('-', "");
    let mut row: Vec<_> = args.into_iter().map(Some).collect();
    let mut settings = row.split_off(5);
    if settings[10].as_deref() == Some("") {
        settings[10] = None;
    }
    let owner = parse_spill_owner(&vec![row], subscription, generation)?;
    Ok((owner, Settings::parse(&vec![settings])?))
}

pub(super) fn reclaim_dropped(args: Vec<String>) -> Result<()> {
    let (owner, settings) = dropped_args(args)?;
    SpillCoordinator::reconcile_dropped(
        &settings.registry,
        settings.index,
        &settings.root,
        settings.data,
        settings.limits,
        owner,
    )?;
    Ok(())
}

fn confirmed(rows: &Rows) -> bool {
    matches!(rows.as_slice(), [row] if matches!(row.as_slice(),[Some(value)] if value=="true"))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cleanup_arguments_preserve_owner_and_optional_step() {
        let mut args: Vec<_> = [
            "-1",
            "123",
            "8",
            "12345678-1234-4321-8888-0123456789ab",
            "9",
            "/data with spaces",
            "/registry",
            "10",
            "12",
            "10",
            "13",
            "8388608",
            "4194304",
            "1024",
            "2097152",
            "",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let (owner, settings) = dropped_args(args.clone()).unwrap();
        assert_eq!(owner.system, u64::MAX);
        assert_eq!(owner.stream, 0x123456781234432188880123456789ab);
        assert_eq!(settings.step, 1 << 20);
        assert_eq!(settings.data.directory_inode, 12);
        args[4] = "0".into();
        assert!(dropped_args(args.clone()).is_err());
        args.pop();
        assert!(dropped_args(args).is_err());
    }

    #[test]
    fn settings_require_distinct_pinned_directories_and_one_owner_selector() {
        let mut rows = vec![
            [
                "/data",
                "/registry",
                "10",
                "200",
                "10",
                "201",
                "8388608",
                "6291456",
                "67108864",
                "7340032",
                "262144",
            ]
            .map(|s| Some(s.to_string()))
            .to_vec(),
        ];
        let settings = Settings::parse(&rows).unwrap();
        let mut command = Command::new("worker");
        settings.configure(&mut command);
        assert!(
            command
                .get_envs()
                .any(|(k, v)| k == "LAKE_DIRECT_SPILL_BINDING"
                    && v == Some("10:200:10:201".as_ref()))
        );
        for (name, want) in [
            ("LAKE_DIRECT_SPILL_BYTES", "8388608"),
            ("LAKE_DIRECT_FILESYSTEM_BYTES", "6291456"),
            ("LAKE_DIRECT_MIN_FREE_BYTES", "67108864"),
            ("LAKE_DIRECT_EXTENT_BYTES", "7340032"),
            ("LAKE_DIRECT_SPILL_STEP_BYTES", "262144"),
        ] {
            assert!(
                command
                    .get_envs()
                    .any(|(k, v)| k == name && v == Some(want.as_ref()))
            );
        }
        for (idx, value) in [
            (6, "0"),
            (6, "1073741825"),
            (7, "1099511627777"),
            (8, "0"),
            (9, "8388609"),
            (9, "null"),
            (9, "-1"),
            (10, "0"),
            (10, "7340033"),
            (10, "null"),
            (10, "-1"),
        ] {
            let mut invalid = rows.clone();
            invalid[0][idx] = Some(value.into());
            assert!(Settings::parse(&invalid).is_err());
        }
        rows[0][10] = None;
        assert_eq!(Settings::parse(&rows).unwrap().step, 1 << 20);
        rows[0][9] = Some("262144".into());
        assert_eq!(Settings::parse(&rows).unwrap().step, 262144);
        rows[0][5] = Some("200".into());
        assert!(Settings::parse(&rows).is_err());
        rows[0][5] = Some("0".into());
        assert!(Settings::parse(&rows).is_err());
        rows[0][5] = Some("202".into());
        rows[0][0] = Some("relative".into());
        assert!(Settings::parse(&rows).is_err());
        rows[0][0] = None;
        assert!(Settings::parse(&rows).is_err());
        assert!(!confirmed(&vec![vec![Some("true".into())]; 2]));
        assert!(!confirmed(&vec![vec![None]]));
        assert!(confirmed(&vec![vec![Some("true".into())]]));
    }
}
