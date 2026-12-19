# Polaris alternating writers lose an external append

On 19 December 2026, all three isolated trials lost a PyIceberg append from the current snapshot after a successful pg_lake INSERT. **Use a single writer per table on this runtime.** Even sequential commits and fresh PostgreSQL sessions reproduced the failure. This is a standalone upstream interoperability experiment. Neither replication pipeline ran. REST catalogs remain outside the packaged support boundary.

## Reproduction

Use a disposable catalog. The PostgreSQL database and Polaris warehouse were both named `dualtest`. With pg_lake's default location prefix at `s3://lake-lab/iceberg`, set the Polaris catalog base to `s3://lake-lab/iceberg/dualtest`. An earlier run omitted the database suffix and PostgreSQL accepted CREATE while Polaris rejected the location with HTTP 403. The seed INSERT then failed with HTTP 404. MinIO needed the bucket hostname alias `lake-lab.storage` for Polaris. Autovacuum was disabled.

Use a fresh schema per trial. Commit each statement separately with the built-in REST catalog configured for Polaris.

```sql
CREATE SCHEMA trial;
CREATE TABLE trial.events (id bigint, v bigint) USING iceberg WITH (catalog='rest');
INSERT INTO trial.events VALUES (1,10);
CREATE TABLE trial.reader () USING iceberg WITH (catalog='rest', read_only=true,
    catalog_name='dualtest', catalog_namespace='trial', catalog_table_name='events');
```

Using a PyIceberg REST catalog connected to the same warehouse, append once and record the snapshot ID.

```python
import pyarrow as pa
table = catalog.load_table(('trial', 'events'))
table.append(pa.table({'id': [2], 'v': [20]}))
external = catalog.load_table(('trial', 'events')).current_snapshot().snapshot_id
```

Scan both relations in fresh PostgreSQL connections and reload the PyIceberg table after each commit. In the first run, `UPDATE trial.events SET v=21 WHERE id=2` affected zero rows. Omit this step for the two insert-only controls. Run `INSERT INTO trial.events VALUES (3,30)`. All three INSERTs reported success.

| Committed step | Writable pg_lake IDs | Read-only pg_lake IDs | PyIceberg IDs |
|---|---|---|---|
| pg_lake seed | 1 | 1 | 1 |
| PyIceberg append | 1 | 1, 2 | 1, 2 |
| pg_lake insert | 1, 3 | 1, 3 | 1, 3 |

Both insert-only controls used a new writer connection for the last INSERT. In each, the new snapshot named the external snapshot as its parent. Only two one-row files were live. Reloading the table and running `table.scan(snapshot_id=external).to_arrow()` still returned IDs 1 and 2. This establishes a lost row in the current snapshot. Physical deletion and long-term recoverability were not tested.

| Schema | Seed | External append | Subsequent pg_lake insert |
|---|---|---|---|
| dualtestf2a1b1ef | 3134845344275826251 | 2657468315448730875 | 6256692179621416369 |
| dualtest7553cde8 | 7040926467279200568 | 747688707827497594 | 9116473138697482226 |
| dualtestf8ab6587 | 7521776614095479689 | 5958748415245562420 | 5428762748082985151 |

The result is consistent with pg_lake keeping [file inventory locally](https://github.com/Snowflake-Labs/pg_lake/blob/8180647d4535fdb1ed223f92f301ba6094a8ec3e/pg_lake_iceberg/src/iceberg/catalog.c#L317-L323) while fetching metadata from Polaris. The exact code path causing the omission was not instrumented. OLake, simultaneous writers and other releases were not tested.

## Runtime identities

- Repository `2051e5dd7a5845ae4120e0c6a50420c2d53d7dbd`, Linux ARM64 Docker lab, PostgreSQL 18.6, pg_lake 3.6. Image revision label and submodule `8180647d4535fdb1ed223f92f301ba6094a8ec3e`. The lab image had no release patchset marker.
- PostgreSQL and pgduck image SHA-256 `9759600af4b0ec67aae1b420bbdac1c2bd25c966e36bdb9a1abce38ef9da43cd`.
- pg_lake_table.so SHA-256 `3ee74ab3e71c025fd09715ea7f90d1656dc24f6080a321086a5d42d4de515fc8`, pg_lake_iceberg.so SHA-256 `9f50d2821ee197d3b8b275d9ed2376b024370ce051162682ddde72b945527ea4`.
- Polaris 1.9.1 in-memory image SHA-256 `f2a9a03f4e6ef40045c629bbd0d83d404f638e5900759438f5f4b6711a93d61c`, MinIO [pinned lab service](../../deploy/docker-compose/compose.yml), PyIceberg 0.12.0, PyArrow 26.0.1, psycopg 3.3.10.
