//! Decode the controller's admission result before launching a native worker.

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Phase {
    Bootstrap,
    Capture,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Admission<'a> {
    Parked,
    WaitingForKeeper,
    Ready(PreparedWorker<'a>),
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct PreparedWorker<'a> {
    pub phase: Phase,
    pub control_schema: &'a str,
    pub cdc_buffer_bytes: usize,
}

pub(crate) fn parse_prepared_worker(
    rows: &[Vec<Option<String>>],
    subscription: i64,
) -> Result<Admission<'_>, &'static str> {
    let row = match rows {
        // The controller commits a terminal admission failure and launch fence
        // before returning zero rows.
        [] => return Ok(Admission::Parked),
        [row] => row,
        _ => return Err("multiple native worker preparation rows"),
    };
    if let [Some(schema), None, None] = row.as_slice() {
        if *schema == format!("lake_direct_{subscription}") {
            return Ok(Admission::WaitingForKeeper);
        }
    }
    let [
        Some(control_schema),
        Some(activated),
        Some(cdc_buffer_bytes),
    ] = row.as_slice()
    else {
        return Err("invalid native worker preparation row");
    };
    if *control_schema != format!("lake_direct_{subscription}") {
        return Err("invalid native control schema");
    }
    let phase = match activated.as_str() {
        "false" => Phase::Bootstrap,
        "true" => Phase::Capture,
        _ => return Err("invalid native activation status"),
    };
    let bytes = cdc_buffer_bytes
        .parse::<usize>()
        .map_err(|_| "invalid native CDC buffer bytes")?;
    if !(1..=8_388_608).contains(&bytes) || *cdc_buffer_bytes != bytes.to_string() {
        return Err("invalid native CDC buffer bytes");
    }
    Ok(Admission::Ready(PreparedWorker {
        phase,
        control_schema,
        cdc_buffer_bytes: bytes,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(schema: &str, activated: &str, buffer: &str) -> Vec<Option<String>> {
        [schema, activated, buffer]
            .into_iter()
            .map(|value| Some(value.to_owned()))
            .collect()
    }

    #[test]
    fn dispatches_bootstrap_and_capture_from_the_controller() {
        for (activated, phase, buffer) in [
            ("false", Phase::Bootstrap, 1),
            ("true", Phase::Capture, 8_388_608),
        ] {
            let rows = [row("lake_direct_42", activated, &buffer.to_string())];
            assert_eq!(
                parse_prepared_worker(&rows, 42),
                Ok(Admission::Ready(PreparedWorker {
                    phase,
                    control_schema: "lake_direct_42",
                    cdc_buffer_bytes: buffer,
                }))
            );
        }
    }

    #[test]
    fn only_a_scoped_pending_row_waits_for_the_keeper() {
        let pending = [vec![Some("lake_direct_42".to_owned()), None, None]];
        assert_eq!(
            parse_prepared_worker(&pending, 42),
            Ok(Admission::WaitingForKeeper)
        );
        assert!(parse_prepared_worker(&pending, 41).is_err());
    }

    #[test]
    fn no_rows_are_a_terminal_fence() {
        assert_eq!(parse_prepared_worker(&[], 42), Ok(Admission::Parked));
    }

    #[test]
    fn rejects_wrong_cardinality_and_null_fields() {
        let valid = row("lake_direct_42", "false", "1");
        assert!(parse_prepared_worker(&[valid.clone(), valid.clone()], 42).is_err());
        assert!(parse_prepared_worker(&[valid[..2].to_vec()], 42).is_err());
        let mut extra_column = valid.clone();
        extra_column.push(Some("unexpected".to_owned()));
        assert!(parse_prepared_worker(&[extra_column], 42).is_err());
        for field in 0..valid.len() {
            let mut missing = valid.clone();
            missing[field] = None;
            assert!(parse_prepared_worker(&[missing], 42).is_err());
        }
    }

    #[test]
    fn rejects_invalid_controller_values() {
        for schema in ["", "lake_direct", "lake_direct_41", "lake_direct_042"] {
            assert!(parse_prepared_worker(&[row(schema, "false", "1")], 42).is_err());
        }
        for activated in ["", "t", "f", "TRUE", "false "] {
            assert!(parse_prepared_worker(&[row("lake_direct_42", activated, "1")], 42).is_err());
        }
        for buffer in [
            "",
            "0",
            "-1",
            "+1",
            "01",
            "1 ",
            "8.0",
            "8388609",
            "4294967296",
        ] {
            assert!(parse_prepared_worker(&[row("lake_direct_42", "false", buffer)], 42).is_err());
        }
    }
}
