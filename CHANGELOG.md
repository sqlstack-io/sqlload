# Changelog

## [0.129.1](https://github.com/sqlstack-io/sqlload/compare/v0.129.0...v0.129.1) (2027-01-02)


### Bug Fixes

* **query:** return every DuckDB column when a parameter has no type ([#572](https://github.com/sqlstack-io/sqlload/issues/572)) ([98cfe55](https://github.com/sqlstack-io/sqlload/commit/98cfe5537087a4f6f6b72e3f274f6e79ea1745c8))

## [0.129.0](https://github.com/sqlstack-io/sqlload/compare/v0.128.0...v0.129.0) (2027-01-01)


### Features

* plan a session query table from its columns' names ([#568](https://github.com/sqlstack-io/sqlload/issues/568)) ([e45f698](https://github.com/sqlstack-io/sqlload/commit/e45f698dfd24f6488fb3faa258d27b35765047f8))
* read AWS profiles from ~/.aws/config for S3 keys ([#571](https://github.com/sqlstack-io/sqlload/issues/571)) ([64e34b3](https://github.com/sqlstack-io/sqlload/commit/64e34b39688331c598059b9317e1879487704488))


### Refactoring

* move the plan view types to plan_text ([#570](https://github.com/sqlstack-io/sqlload/issues/570)) ([178e20b](https://github.com/sqlstack-io/sqlload/commit/178e20b31593210913f294e6d73149700304d9de))

## [0.128.0](https://github.com/sqlstack-io/sqlload/compare/v0.127.0...v0.128.0) (2027-01-01)


### ⚠ BREAKING CHANGES

* run read-only queries on BigQuery and Databricks ([#565](https://github.com/sqlstack-io/sqlload/issues/565))

### Features

* run read-only queries on BigQuery and Databricks ([#565](https://github.com/sqlstack-io/sqlload/issues/565)) ([c110da6](https://github.com/sqlstack-io/sqlload/commit/c110da647eb32f6f631343b774ec311950ef5d4b))


### Bug Fixes

* load Parquet timestamps into timestamp_ntz and date in place on Snowflake ([#567](https://github.com/sqlstack-io/sqlload/issues/567)) ([33c2180](https://github.com/sqlstack-io/sqlload/commit/33c21804266c49fd89897c97391844b128064cfe))

## [0.127.0](https://github.com/sqlstack-io/sqlload/compare/v0.126.1...v0.127.0) (2027-01-01)


### Features

* **query:** a stable read-only query module for Postgres and DuckDB ([#563](https://github.com/sqlstack-io/sqlload/issues/563)) ([d9c6a01](https://github.com/sqlstack-io/sqlload/commit/d9c6a019f393b2cd485e49fd7aeb549f03078182))

## [0.126.1](https://github.com/sqlstack-io/sqlload/compare/v0.126.0...v0.126.1) (2026-12-31)


### Maintenance

* **deps:** build on DuckDB 2.0.1 ([#561](https://github.com/sqlstack-io/sqlload/issues/561)) ([78ca278](https://github.com/sqlstack-io/sqlload/commit/78ca27817b6af5373a47d72bc415e3b5268d6cfa))

## [0.126.0](https://github.com/sqlstack-io/sqlload/compare/v0.125.1...v0.126.0) (2026-12-31)


### Features

* **clickhouse:** load into existing Date and DateTime64(3) columns, and drop removed columns on a full replace ([#559](https://github.com/sqlstack-io/sqlload/issues/559)) ([e86e934](https://github.com/sqlstack-io/sqlload/commit/e86e93480e87691b4e8dac758b63ee7bc81dcf31))

## [0.125.1](https://github.com/sqlstack-io/sqlload/compare/v0.125.0...v0.125.1) (2026-12-31)


### Bug Fixes

* fail plan when a kept case twin's files disagree on its type ([#557](https://github.com/sqlstack-io/sqlload/issues/557)) ([2f2f913](https://github.com/sqlstack-io/sqlload/commit/2f2f91318ba96642277cdc52234e22a6d871fe92))

## [0.125.0](https://github.com/sqlstack-io/sqlload/compare/v0.124.0...v0.125.0) (2026-12-30)


### ⚠ BREAKING CHANGES

* **snowflake:** TYPEOF of an array(float) element on Snowflake is now DOUBLE on every route, where SQLLoad's own routes gave INTEGER or DECIMAL for whole and short values, and TO_JSON of such a column now writes Snowflake's double text, such as 1.000000000000000e+00, instead of 1.

### Bug Fixes

* **snowflake:** load every float array element as a double ([#555](https://github.com/sqlstack-io/sqlload/issues/555)) ([600d4da](https://github.com/sqlstack-io/sqlload/commit/600d4da39272c4d80cf3d536c01dd5a470dabcdb))

## [0.124.0](https://github.com/sqlstack-io/sqlload/compare/v0.123.5...v0.124.0) (2026-12-30)


### ⚠ BREAKING CHANGES

* a load whose nested values hold NaN or infinities, which used to pass with nulls, now fails outside Snowflake. Set on_nonfinite = "null" to keep the old result, or pin the column as array(float) to keep the values.
* a load whose nested values hold NaN or infinities, which used to pass with nulls, now fails outside Snowflake. Set on_nonfinite = "null" to keep the old result, or pin the column as array(float) to keep the values.

### Bug Fixes

* load Arrow data a table function returns ([#554](https://github.com/sqlstack-io/sqlload/issues/554)) ([1725538](https://github.com/sqlstack-io/sqlload/commit/1725538cf1166b75c49c2f7761135a6458f2633b))
* load NaN and infinities through unnesting and map flattening ([#553](https://github.com/sqlstack-io/sqlload/issues/553)) ([cfab153](https://github.com/sqlstack-io/sqlload/commit/cfab1534cb6cdd850dd631734e43485ea0762a19))
* refuse NaN and infinities inside json values instead of loading them as null ([#550](https://github.com/sqlstack-io/sqlload/issues/550)) ([16ea7c6](https://github.com/sqlstack-io/sqlload/commit/16ea7c672c763e506276c721038ad683311d024d))

## [0.123.5](https://github.com/sqlstack-io/sqlload/compare/v0.123.4...v0.123.5) (2026-12-30)


### Bug Fixes

* load Parquet 32-bit floats inside lists and whole rows in place on Snowflake ([#549](https://github.com/sqlstack-io/sqlload/issues/549)) ([3d136b9](https://github.com/sqlstack-io/sqlload/commit/3d136b91f8fcfa249c6a1427f00e59e42dad6f0d))

## [0.123.4](https://github.com/sqlstack-io/sqlload/compare/v0.123.3...v0.123.4) (2026-12-30)


### Bug Fixes

* **snowflake:** parse native ARRAY and OBJECT values as JSON ([#547](https://github.com/sqlstack-io/sqlload/issues/547)) ([b37f376](https://github.com/sqlstack-io/sqlload/commit/b37f376214a8a7404fb9f499cf3af73e8a3d3c8d))

## [0.123.3](https://github.com/sqlstack-io/sqlload/compare/v0.123.2...v0.123.3) (2026-12-30)


### Bug Fixes

* keep NaN and infinities in Snowflake float arrays ([#545](https://github.com/sqlstack-io/sqlload/issues/545)) ([ca9f861](https://github.com/sqlstack-io/sqlload/commit/ca9f861f71d8c19a8fc4201dfadac7d0f0aa8943))

## [0.123.2](https://github.com/sqlstack-io/sqlload/compare/v0.123.1...v0.123.2) (2026-12-29)


### Bug Fixes

* load Parquet float lists and whole rows with floats in place on Snowflake ([#543](https://github.com/sqlstack-io/sqlload/issues/543)) ([65b1df4](https://github.com/sqlstack-io/sqlload/commit/65b1df4cf2e5bab6e41c321eb7619ea8dd96af61))

## [0.123.1](https://github.com/sqlstack-io/sqlload/compare/v0.123.0...v0.123.1) (2026-12-29)


### Bug Fixes

* load hour-only offsets in place on Snowflake and name a bad pinned value ([#541](https://github.com/sqlstack-io/sqlload/issues/541)) ([c9e3dff](https://github.com/sqlstack-io/sqlload/commit/c9e3dffa821d6cdc1ec21c4e6c22f1560c20ec5a))

## [0.123.0](https://github.com/sqlstack-io/sqlload/compare/v0.122.3...v0.123.0) (2026-12-28)


### Features

* load files rewritten in place and handle partitions whose files left the folder ([#539](https://github.com/sqlstack-io/sqlload/issues/539)) ([93f6627](https://github.com/sqlstack-io/sqlload/commit/93f66279f4614f5d87582022feb7c2627fb1b9c3))

## [0.122.3](https://github.com/sqlstack-io/sqlload/compare/v0.122.2...v0.122.3) (2026-12-28)


### Bug Fixes

* a CSV column pinned as bool loads into Snowflake in place, instead of failing with a SQL compilation error ([4be02f7](https://github.com/sqlstack-io/sqlload/commit/4be02f781ba81deca021db8f1baff05a92facdc3))
* Snowflake loads pinned CSV columns, all-NULL Parquet columns, simple Parquet lists, Parquet record shape and paths with spaces in place ([133d4e9](https://github.com/sqlstack-io/sqlload/commit/133d4e9da44f2ecb2ee799cd0ac1133630c507c8))

## [0.122.2](https://github.com/sqlstack-io/sqlload/compare/v0.122.1...v0.122.2) (2026-12-28)


### Bug Fixes

* a session table's first load that fails leaves no table ([#533](https://github.com/sqlstack-io/sqlload/issues/533)) ([0d13a5e](https://github.com/sqlstack-io/sqlload/commit/0d13a5e6846699681ad6544d8c93e4ac92457bb7))

## [0.122.1](https://github.com/sqlstack-io/sqlload/compare/v0.122.0...v0.122.1) (2026-12-28)


### Bug Fixes

* Snowflake sources read every column when the session sets QUOTED_IDENTIFIERS_IGNORE_CASE ([#532](https://github.com/sqlstack-io/sqlload/issues/532)) ([1b2c508](https://github.com/sqlstack-io/sqlload/commit/1b2c5080b9517f54cf19d6429d56cdde110ebf45))

## [0.122.0](https://github.com/sqlstack-io/sqlload/compare/v0.121.2...v0.122.0) (2026-12-23)


### Features

* cursor delete_insert session tables trim to the source's newest value, and date cursors take midnight UTC ([#530](https://github.com/sqlstack-io/sqlload/issues/530)) ([6b9fa19](https://github.com/sqlstack-io/sqlload/commit/6b9fa19d3e5ae788dd843299cd1e3ef91185a312))

## [0.121.2](https://github.com/sqlstack-io/sqlload/compare/v0.121.1...v0.121.2) (2026-12-23)


### Bug Fixes

* refused empty session reads change nothing, late partitions are warned of, and local folders name the right fix ([#528](https://github.com/sqlstack-io/sqlload/issues/528)) ([9436bc3](https://github.com/sqlstack-io/sqlload/commit/9436bc37b0d0771e1abd374b0c80e5d2bc6143b1))

## [0.121.1](https://github.com/sqlstack-io/sqlload/compare/v0.121.0...v0.121.1) (2026-12-23)


### Bug Fixes

* clearer plan fixes, pins that resolve file type conflicts, Databricks folder removal, and spelling collisions ([#525](https://github.com/sqlstack-io/sqlload/issues/525)) ([e339d8c](https://github.com/sqlstack-io/sqlload/commit/e339d8cfe2d120668e9af1b06fbe3bf1e50b8f18))

## [0.121.0](https://github.com/sqlstack-io/sqlload/compare/v0.120.0...v0.121.0) (2026-12-22)


### Features

* read 32-bit integer columns as int32 ([#524](https://github.com/sqlstack-io/sqlload/issues/524)) ([3a1b0ca](https://github.com/sqlstack-io/sqlload/commit/3a1b0cac24abc5021131fd2064f0a969edfe8c46))


### Bug Fixes

* name the flag that allows a table rebuild in the load's error ([#521](https://github.com/sqlstack-io/sqlload/issues/521)) ([80267db](https://github.com/sqlstack-io/sqlload/commit/80267db322753e23c559d688bd85a74decb26c8e))

## [0.120.0](https://github.com/sqlstack-io/sqlload/compare/v0.119.0...v0.120.0) (2026-12-22)


### Features

* name each column change's statement on its plan line ([#519](https://github.com/sqlstack-io/sqlload/issues/519)) ([373b5d5](https://github.com/sqlstack-io/sqlload/commit/373b5d563919b8e44b0c1f9c8e4c1e9bfa1a4f26))

## [0.119.0](https://github.com/sqlstack-io/sqlload/compare/v0.118.0...v0.119.0) (2026-12-22)


### Features

* gate a session query's widens by auto_widen, and rebuild ClickHouse index and projection columns on --reload ([#518](https://github.com/sqlstack-io/sqlload/issues/518)) ([3e45dfa](https://github.com/sqlstack-io/sqlload/commit/3e45dfafab1bd5b1ec2170c78fdeea87223614ea))


### Bug Fixes

* refuse at plan to widen a ClickHouse key column ([#516](https://github.com/sqlstack-io/sqlload/issues/516)) ([86bdf3c](https://github.com/sqlstack-io/sqlload/commit/86bdf3c48743ef8641b9bfeffec0b92cf0294d09))

## [0.118.0](https://github.com/sqlstack-io/sqlload/compare/v0.117.0...v0.118.0) (2026-12-22)


### Features

* load Snowflake files in place from a file_stage, and check a replace on its build table ([#514](https://github.com/sqlstack-io/sqlload/issues/514)) ([ea4da8f](https://github.com/sqlstack-io/sqlload/commit/ea4da8f0dfcb71c348bdacc951e5e1dd36ced15e))

## [0.117.0](https://github.com/sqlstack-io/sqlload/compare/v0.116.0...v0.117.0) (2026-12-22)


### Features

* cancel Postgres statements with the protocol cancel request ([#512](https://github.com/sqlstack-io/sqlload/issues/512)) ([720d3d3](https://github.com/sqlstack-io/sqlload/commit/720d3d3624624b1b7c127bf0b664b65aa128e489))

## [0.116.0](https://github.com/sqlstack-io/sqlload/compare/v0.115.0...v0.116.0) (2026-12-21)


### Features

* let a cancel stop statements reading a Postgres source ([#509](https://github.com/sqlstack-io/sqlload/issues/509)) ([e2d0c99](https://github.com/sqlstack-io/sqlload/commit/e2d0c9993cc7069642b034efe11cd4c2d4099698))


### Bug Fixes

* let a load cancel stop its wait for shared memory ([#510](https://github.com/sqlstack-io/sqlload/issues/510)) ([1ebd5a4](https://github.com/sqlstack-io/sqlload/commit/1ebd5a4b7b1d4d7adcbd01b62c5b51efea7c1fa4))

## [0.115.0](https://github.com/sqlstack-io/sqlload/compare/v0.114.0...v0.115.0) (2026-12-21)


### Features

* interrupt running statements when a load is cancelled ([#506](https://github.com/sqlstack-io/sqlload/issues/506)) ([c62cec7](https://github.com/sqlstack-io/sqlload/commit/c62cec7997a8df30106fc75b3869c4c7ddbf72bc))

## [0.114.0](https://github.com/sqlstack-io/sqlload/compare/v0.113.1...v0.114.0) (2026-12-21)


### Features

* cancel a load from outside it, and resolve destinations through the connection ([#504](https://github.com/sqlstack-io/sqlload/issues/504)) ([6d06c0f](https://github.com/sqlstack-io/sqlload/commit/6d06c0f5bf92e48938debeb827062673cda34565))

## [0.113.1](https://github.com/sqlstack-io/sqlload/compare/v0.113.0...v0.113.1) (2026-12-21)


### Bug Fixes

* count rows written to a files target as read ([#502](https://github.com/sqlstack-io/sqlload/issues/502)) ([d53375b](https://github.com/sqlstack-io/sqlload/commit/d53375bc55f8b9d816a29ecc11c1d8d76b2d1a31))

## [0.113.0](https://github.com/sqlstack-io/sqlload/compare/v0.112.1...v0.113.0) (2026-12-21)


### Features

* guard sink deliveries into existing and BigQuery tables ([#500](https://github.com/sqlstack-io/sqlload/issues/500)) ([1ea83bd](https://github.com/sqlstack-io/sqlload/commit/1ea83bdce3b27ed18db75977e44e33bec783350f))

## [0.112.1](https://github.com/sqlstack-io/sqlload/compare/v0.112.0...v0.112.1) (2026-12-20)


### Bug Fixes

* **duckdb:** checkpoint before a merge rebuild reads row ids ([#498](https://github.com/sqlstack-io/sqlload/issues/498)) ([cca43e6](https://github.com/sqlstack-io/sqlload/commit/cca43e6814aa33f8dac1ec8c26ecbf8a097be256))

## [0.112.0](https://github.com/sqlstack-io/sqlload/compare/v0.111.1...v0.112.0) (2026-12-20)


### Features

* share one memory budget across concurrent loads ([#495](https://github.com/sqlstack-io/sqlload/issues/495)) ([c149240](https://github.com/sqlstack-io/sqlload/commit/c1492407b42ecd64bf878f95ec8245114bc25560))

## [0.111.1](https://github.com/sqlstack-io/sqlload/compare/v0.111.0...v0.111.1) (2026-12-20)


### Bug Fixes

* add Postgres columns in their own short transaction before a reload refills the table ([#491](https://github.com/sqlstack-io/sqlload/issues/491)) ([6dcf65a](https://github.com/sqlstack-io/sqlload/commit/6dcf65a2e3941e943315f77f04776bb229ea5e29))

## [0.111.0](https://github.com/sqlstack-io/sqlload/compare/v0.110.0...v0.111.0) (2026-12-20)


### ⚠ BREAKING CHANGES

* add new source columns to Postgres tables SQLLoad didn't create ([#488](https://github.com/sqlstack-io/sqlload/issues/488))

### Features

* add new source columns to Postgres tables SQLLoad didn't create ([#488](https://github.com/sqlstack-io/sqlload/issues/488)) ([a0a5a19](https://github.com/sqlstack-io/sqlload/commit/a0a5a19660ea31b12e1ff2ff2c325051384cf67e))


### Bug Fixes

* name the table and lock holders on a Postgres ALTER lock timeout, and check partition owners ([#490](https://github.com/sqlstack-io/sqlload/issues/490)) ([c028dda](https://github.com/sqlstack-io/sqlload/commit/c028dda16f49828c320e28d7ee6cb94c46085e09))

## [0.110.0](https://github.com/sqlstack-io/sqlload/compare/v0.109.0...v0.110.0) (2026-12-19)


### Features

* reload a Postgres table in place ([#485](https://github.com/sqlstack-io/sqlload/issues/485)) ([3ffd4e5](https://github.com/sqlstack-io/sqlload/commit/3ffd4e5293098d3e29e1e95a5b54f65f173e1ab6))

## [0.109.0](https://github.com/sqlstack-io/sqlload/compare/v0.108.1...v0.109.0) (2026-12-19)


### Features

* resolve where a project's query tables load without connecting ([#483](https://github.com/sqlstack-io/sqlload/issues/483)) ([5cccd43](https://github.com/sqlstack-io/sqlload/commit/5cccd431df07160c69568d27c712d0dd223a3cf3))


### Bug Fixes

* refuse a DuckDB or MotherDuck target when SQLLoad is built without DuckDB ([#482](https://github.com/sqlstack-io/sqlload/issues/482)) ([df99e80](https://github.com/sqlstack-io/sqlload/commit/df99e806f9f086840ea2acbcc6343dc39d2c9a55))

## [0.108.1](https://github.com/sqlstack-io/sqlload/compare/v0.108.0...v0.108.1) (2026-12-19)


### Bug Fixes

* stop a cursor load into a table with rows but no cursor value ([#480](https://github.com/sqlstack-io/sqlload/issues/480)) ([3eff0da](https://github.com/sqlstack-io/sqlload/commit/3eff0da10c59d87c73942c26bc663a83874c31a7))

## [0.108.0](https://github.com/sqlstack-io/sqlload/compare/v0.107.0...v0.108.0) (2026-12-19)


### Features

* **load:** load tables SQLLoad didn't create as they are ([#478](https://github.com/sqlstack-io/sqlload/issues/478)) ([ad182de](https://github.com/sqlstack-io/sqlload/commit/ad182de58f00f14eb8275501cec8f9ef34ea9f83))
* **session:** read a source through a caller's session ([#476](https://github.com/sqlstack-io/sqlload/issues/476)) ([5403b61](https://github.com/sqlstack-io/sqlload/commit/5403b61a115d9625c7ccc1a59c49c164fa719bb7))
* **session:** read Snowflake, BigQuery and Databricks session sources ([#477](https://github.com/sqlstack-io/sqlload/issues/477)) ([61080fb](https://github.com/sqlstack-io/sqlload/commit/61080fb9673b8dd98eafc91491fd4158963e71e2))


### Bug Fixes

* **snowflake:** say which credentials an external stage was listed with and how to change them ([#474](https://github.com/sqlstack-io/sqlload/issues/474)) ([42348db](https://github.com/sqlstack-io/sqlload/commit/42348db6234b5548fb924cda1e1d42194d712f41))


### Documentation

* **session:** MotherDuck session sources are untested ([#479](https://github.com/sqlstack-io/sqlload/issues/479)) ([2f4d3a3](https://github.com/sqlstack-io/sqlload/commit/2f4d3a3e6a277a9dea0aa569befca4248e8d6343))

## [0.107.0](https://github.com/sqlstack-io/sqlload/compare/v0.106.0...v0.107.0) (2026-12-18)


### Features

* **bigquery:** let a connection leave out location ([#470](https://github.com/sqlstack-io/sqlload/issues/470)) ([40abe44](https://github.com/sqlstack-io/sqlload/commit/40abe442c9ab33216bd99985c8b99517e591fb57))
* **databricks:** sign in with a token, such as a personal access token ([#473](https://github.com/sqlstack-io/sqlload/issues/473)) ([9c795a3](https://github.com/sqlstack-io/sqlload/commit/9c795a3ca76c9bda2f2069d1d30b7e5fd8cf5b94))
* **snowflake:** sign in with a token, OAuth or workload identity without naming a user ([#472](https://github.com/sqlstack-io/sqlload/issues/472)) ([2e08f4e](https://github.com/sqlstack-io/sqlload/commit/2e08f4e9c3909f00cf3dfc66591c089bc6c8bc2d))


### Bug Fixes

* tag the connection keys SQLBuild already reads ([#469](https://github.com/sqlstack-io/sqlload/issues/469)) ([5c100ab](https://github.com/sqlstack-io/sqlload/commit/5c100ab42f6277fd9ecdb038c76388a2a1a85b8f))

## [0.106.0](https://github.com/sqlstack-io/sqlload/compare/v0.105.0...v0.106.0) (2026-12-18)


### Features

* **snowflake:** sign in with workload identity ([#467](https://github.com/sqlstack-io/sqlload/issues/467)) ([7bc4d9e](https://github.com/sqlstack-io/sqlload/commit/7bc4d9e34bee9802841afaa6e51d406493929397))

## [0.105.0](https://github.com/sqlstack-io/sqlload/compare/v0.104.3...v0.105.0) (2026-12-18)


### Features

* **clickhouse:** take a connection's settings from its dsn ([#465](https://github.com/sqlstack-io/sqlload/issues/465)) ([9f439fa](https://github.com/sqlstack-io/sqlload/commit/9f439fab78e21128498b6e1832f795d58db657c9))
* **postgres:** act as a connection's role in every session ([#466](https://github.com/sqlstack-io/sqlload/issues/466)) ([80afc50](https://github.com/sqlstack-io/sqlload/commit/80afc506c6ffe004ace5c820ef316e538a6e8719))
* **postgres:** connect through libpq's multi-host settings ([#462](https://github.com/sqlstack-io/sqlload/issues/462)) ([fd8813f](https://github.com/sqlstack-io/sqlload/commit/fd8813fde30600affd723810886d998ff31a7be2))
* **postgres:** take libpq's TLS defaults, allow and system roots ([#464](https://github.com/sqlstack-io/sqlload/issues/464)) ([0ca46ac](https://github.com/sqlstack-io/sqlload/commit/0ca46ac6ea8589b525d613d07e81bc442f83da33))

## [0.104.3](https://github.com/sqlstack-io/sqlload/compare/v0.104.2...v0.104.3) (2026-12-18)


### Bug Fixes

* **snowflake:** load into a schema the role owns without CREATE SCHEMA on the database ([#460](https://github.com/sqlstack-io/sqlload/issues/460)) ([87b24d9](https://github.com/sqlstack-io/sqlload/commit/87b24d9eb9cc6681f67c92a09e80a69c00b0c887))

## [0.104.2](https://github.com/sqlstack-io/sqlload/compare/v0.104.1...v0.104.2) (2026-12-18)


### Bug Fixes

* rebuild a DuckDB merge's table beside itself when updating in place won't fit ([#458](https://github.com/sqlstack-io/sqlload/issues/458)) ([467b7d6](https://github.com/sqlstack-io/sqlload/commit/467b7d63c79171c6ff5157cbccb783a1884fb658))

## [0.104.1](https://github.com/sqlstack-io/sqlload/compare/v0.104.0...v0.104.1) (2026-12-17)


### Bug Fixes

* **duckdb:** refuse a merge whose in-place updates DuckDB can't read back within the budget ([#454](https://github.com/sqlstack-io/sqlload/issues/454)) ([21beea4](https://github.com/sqlstack-io/sqlload/commit/21beea45a2ef17b110111dc2ec5115324a472020))
* **files:** keep a column's value when the merging file doesn't have it ([#456](https://github.com/sqlstack-io/sqlload/issues/456)) ([9457cbc](https://github.com/sqlstack-io/sqlload/commit/9457cbcc8dd2a4f6fb5d7d71d194e2a13f54fd91))
* report the load's own peak memory on Linux, not its parent's ([#457](https://github.com/sqlstack-io/sqlload/issues/457)) ([058b246](https://github.com/sqlstack-io/sqlload/commit/058b2468a039861d0bf9f4b39cab090e184457de))

## [0.104.0](https://github.com/sqlstack-io/sqlload/compare/v0.103.0...v0.104.0) (2026-12-17)


### ⚠ BREAKING CHANGES

* **postgres:** take dbname only for a Postgres connection's database ([#452](https://github.com/sqlstack-io/sqlload/issues/452))

### Features

* **clickhouse:** take a connection's database, settings, timeouts and verify ([#450](https://github.com/sqlstack-io/sqlload/issues/450)) ([89257cb](https://github.com/sqlstack-io/sqlload/commit/89257cbbc8f5e3ec3f51203dd1683cda4c1127c5))
* share the DuckDB, MotherDuck, ODBC and SQL Server connection keys ([#451](https://github.com/sqlstack-io/sqlload/issues/451)) ([9014ce4](https://github.com/sqlstack-io/sqlload/commit/9014ce40b640c1297175ef52891cd4476932a9ab))


### Bug Fixes

* **postgres:** take dbname only for a Postgres connection's database ([#452](https://github.com/sqlstack-io/sqlload/issues/452)) ([a396e95](https://github.com/sqlstack-io/sqlload/commit/a396e950b3b887b750c696a645c3f45b0553687d))

## [0.103.0](https://github.com/sqlstack-io/sqlload/compare/v0.102.0...v0.103.0) (2026-12-17)


### Features

* **postgres:** wait at most 30 seconds for a connection when connect_timeout is unset ([#446](https://github.com/sqlstack-io/sqlload/issues/446)) ([2b13032](https://github.com/sqlstack-io/sqlload/commit/2b13032c0a664b75d9ae833859f6f1693b1fea42))


### Bug Fixes

* **postgres:** accept database as another name for dbname ([#448](https://github.com/sqlstack-io/sqlload/issues/448)) ([aca4177](https://github.com/sqlstack-io/sqlload/commit/aca417794ebeb6cf3afe23e01efd0e7baf4c148d))

## [0.102.0](https://github.com/sqlstack-io/sqlload/compare/v0.101.0...v0.102.0) (2026-12-17)


### Features

* **postgres:** fill unset connection keys from libpq's environment and defaults ([#445](https://github.com/sqlstack-io/sqlload/issues/445)) ([659c246](https://github.com/sqlstack-io/sqlload/commit/659c2461e211688dae3ac998b75831f4bd100cac))
* **snowflake:** export the sign-ins and session parameters SQLLoad takes, and correct the key list ([#444](https://github.com/sqlstack-io/sqlload/issues/444)) ([c0b9644](https://github.com/sqlstack-io/sqlload/commit/c0b96449be3e50fa080719bac26e385d9fc53cc3))

## [0.101.0](https://github.com/sqlstack-io/sqlload/compare/v0.100.0...v0.101.0) (2026-12-17)


### ⚠ BREAKING CHANGES

* Postgres `database` is now `dbname`; Snowflake's `auth` table is replaced by `private_key_file`, or `authenticator` with `token` or `oauth_client_id`, `oauth_client_secret` and `oauth_redirect_uri`; Databricks `host` is now `server_hostname` and `warehouse_id` is replaced by `http_path`.
* the moved types are no longer public from sqlload's old paths; import PostgresTls, SslMode and Encryption from sqlload_auth::postgres_tls::models, and DriverSession and SequenceIds from sqlload_auth::snowflake_session::models. The pull request lists every removed item with its replacement.

### Features

* accept the warehouse connection keys SQLBuild and the warehouses' clients use ([#435](https://github.com/sqlstack-io/sqlload/issues/435)) ([175173d](https://github.com/sqlstack-io/sqlload/commit/175173d6cd76f6f3739563285c3e5874e03ae5b6))
* **loader:** tell a load's caller each table's outcome as that table finishes ([#443](https://github.com/sqlstack-io/sqlload/issues/443)) ([f7885ef](https://github.com/sqlstack-io/sqlload/commit/f7885efa107794e58315c2bd7a59ecfc50535ef7))
* **postgres:** take libpq's session keys, service file and password file ([#439](https://github.com/sqlstack-io/sqlload/issues/439)) ([1499091](https://github.com/sqlstack-io/sqlload/commit/14990917ecaceec296709dcaaeeaa2fba2a5d805))
* **snowflake:** sign in with a password and Duo MFA to read Snowflake sources ([#437](https://github.com/sqlstack-io/sqlload/issues/437)) ([3bc3561](https://github.com/sqlstack-io/sqlload/commit/3bc3561e5531a2480723ff89297f5a5afb47ff31))
* **snowflake:** sign in with an inline or encrypted private key, an OAuth token or OAuth client credentials ([#436](https://github.com/sqlstack-io/sqlload/issues/436)) ([3e99432](https://github.com/sqlstack-io/sqlload/commit/3e99432824e043859a1773a1b396f2ef892cd62f))
* **snowflake:** take the connector's session_parameters, login_timeout and network_timeout ([#440](https://github.com/sqlstack-io/sqlload/issues/440)) ([a4511f7](https://github.com/sqlstack-io/sqlload/commit/a4511f7feb5d4d6a6850849977181aa3e502389f))
* tag every warehouse connection key with the tool that reads it ([#438](https://github.com/sqlstack-io/sqlload/issues/438)) ([240a551](https://github.com/sqlstack-io/sqlload/commit/240a551ae7840c689eaa2348a8ccac68480810b1))


### Bug Fixes

* **postgres:** find libpq's service and password files when the caller resolves variables itself ([#442](https://github.com/sqlstack-io/sqlload/issues/442)) ([dc622a6](https://github.com/sqlstack-io/sqlload/commit/dc622a6e1af3bd11f2f0d81dde3d3498e4eec5a3))
* **postgres:** skip a missing or non-file passfile, as libpq does ([#441](https://github.com/sqlstack-io/sqlload/issues/441)) ([4fb9903](https://github.com/sqlstack-io/sqlload/commit/4fb9903ae78eb4b520b803a8bdcd9a0858546b45))


### Refactoring

* move Snowflake's driver session, the Databricks token and Postgres TLS into sqlload-auth ([#433](https://github.com/sqlstack-io/sqlload/issues/433)) ([e1b0449](https://github.com/sqlstack-io/sqlload/commit/e1b04497d626da68ef9e145da42ea7b1d2dfb5a1))

## [0.100.0](https://github.com/sqlstack-io/sqlload/compare/v0.99.0...v0.100.0) (2026-12-16)


### Features

* **snowflake:** name an s3 connection for an external stage's own keys ([#428](https://github.com/sqlstack-io/sqlload/issues/428)) ([9b59d27](https://github.com/sqlstack-io/sqlload/commit/9b59d275e2751e739f09dd1bf764252efa85a0a6))

## [0.99.0](https://github.com/sqlstack-io/sqlload/compare/v0.98.0...v0.99.0) (2026-12-16)


### Features

* **session:** publish the calls a caller's session needs on each warehouse ([#429](https://github.com/sqlstack-io/sqlload/issues/429)) ([5b101a0](https://github.com/sqlstack-io/sqlload/commit/5b101a05cdf288cd0a6d3f3e5bfbe9814d24ef8a))


### Bug Fixes

* **files:** load Parquet columns that carry only the older converted type in place ([#427](https://github.com/sqlstack-io/sqlload/issues/427)) ([44e66f7](https://github.com/sqlstack-io/sqlload/commit/44e66f79a05cbf137224882b5d20e751944aa2e2))

## [0.98.0](https://github.com/sqlstack-io/sqlload/compare/v0.97.0...v0.98.0) (2026-12-12)


### Features

* **session:** publish the options a caller's session takes for each warehouse ([#425](https://github.com/sqlstack-io/sqlload/issues/425)) ([8993841](https://github.com/sqlstack-io/sqlload/commit/89938418d39c03735554cd99f3d80e0d69f4afeb))

## [0.97.0](https://github.com/sqlstack-io/sqlload/compare/v0.96.0...v0.97.0) (2026-12-12)


### ⚠ BREAKING CHANGES

* **session:** SessionConnection.load_method is replaced by options.

### Features

* **session:** reach every warehouse through a caller's session as through SQLLoad's own connection ([#423](https://github.com/sqlstack-io/sqlload/issues/423)) ([d5059dc](https://github.com/sqlstack-io/sqlload/commit/d5059dc614326271a41ef98cb4bf28c29e7d8d42))

## [0.96.0](https://github.com/sqlstack-io/sqlload/compare/v0.95.0...v0.96.0) (2026-12-11)


### Features

* add relative_path_column for each file's path below the source's path ([#421](https://github.com/sqlstack-io/sqlload/issues/421)) ([7443167](https://github.com/sqlstack-io/sqlload/commit/7443167678f47312f7527e6e4df5cc742fc66db8))
* load files whose paths don't match path_columns with NULL path columns ([#419](https://github.com/sqlstack-io/sqlload/issues/419)) ([e3054ab](https://github.com/sqlstack-io/sqlload/commit/e3054abb274b84fd2e5c972f23893501fc6b71f0))

## [0.95.0](https://github.com/sqlstack-io/sqlload/compare/v0.94.0...v0.95.0) (2026-12-11)


### ⚠ BREAKING CHANGES

* sqlload::auth, sqlload::google_identity, sqlload::http, sqlload::time_text::main::now_ms and sqlload::config::models::{SnowflakeConfig, AuthConfig} are gone; import them from the sqlload-auth crate instead (now_ms is sqlload_auth::clock::main::now_ms, and the two settings types are in sqlload_auth::auth::models).

### Features

* read path dates and times written in a format ([#417](https://github.com/sqlstack-io/sqlload/issues/417)) ([cc566e4](https://github.com/sqlstack-io/sqlload/commit/cc566e47c80c9ee6c7f1dd2d1daf22176fc1c77b))


### Refactoring

* move sign-in into a sqlload-auth crate ([#412](https://github.com/sqlstack-io/sqlload/issues/412)) ([ed235aa](https://github.com/sqlstack-io/sqlload/commit/ed235aad0cfd26b8c8d73207d435f3b23f6919df))

## [0.94.0](https://github.com/sqlstack-io/sqlload/compare/v0.93.0...v0.94.0) (2026-12-10)


### ⚠ BREAKING CHANGES

* StoreKind::S3 and ConnectionConfig::S3 gain fields, and s3_builder, s3_keys and s3_key_source take a (profile, keys) pair.

### Features

* let an s3 connection sign in with its own keys ([#415](https://github.com/sqlstack-io/sqlload/issues/415)) ([ebc3958](https://github.com/sqlstack-io/sqlload/commit/ebc395899f603543924bc46e3176913b9b906673))

## [0.93.0](https://github.com/sqlstack-io/sqlload/compare/v0.92.1...v0.93.0) (2026-12-10)


### ⚠ BREAKING CHANGES

* SessionConnection has a load_method field; set it to None to keep the old behaviour.

### Features

* let a caller's Snowflake session COPY files in place from an external stage ([#413](https://github.com/sqlstack-io/sqlload/issues/413)) ([1eca2ea](https://github.com/sqlstack-io/sqlload/commit/1eca2ea6479ce4f03f8c6179f428d78c6d5b3885))

## [0.92.1](https://github.com/sqlstack-io/sqlload/compare/v0.92.0...v0.92.1) (2026-12-07)


### Bug Fixes

* load polars frames with an all-null column ([#409](https://github.com/sqlstack-io/sqlload/issues/409)) ([228588f](https://github.com/sqlstack-io/sqlload/commit/228588f421a718c1f0c13e2605a19f99338594e7))

## [0.92.0](https://github.com/sqlstack-io/sqlload/compare/v0.91.1...v0.92.0) (2026-12-06)


### ⚠ BREAKING CHANGES

* load_tables takes a fourth argument, committed: Option<CommittedRows>; pass None to keep the old behaviour.

### Features

* report a load's committed rows to its caller after each commit ([#407](https://github.com/sqlstack-io/sqlload/issues/407)) ([402fa11](https://github.com/sqlstack-io/sqlload/commit/402fa118a89a51e89c9a3c0bce6b84c44903eb71))


### Documentation

* **website:** note the S3 charts' route under the homepage benchmarks ([#405](https://github.com/sqlstack-io/sqlload/issues/405)) ([c9e3ee5](https://github.com/sqlstack-io/sqlload/commit/c9e3ee5fc1f783179799a09bd71a8e569b73c475))

## [0.91.1](https://github.com/sqlstack-io/sqlload/compare/v0.91.0...v0.91.1) (2026-12-04)


### Bug Fixes

* find existing tables and columns by each warehouse's identifier rules ([#403](https://github.com/sqlstack-io/sqlload/issues/403)) ([668f453](https://github.com/sqlstack-io/sqlload/commit/668f4530ceade0fe16b2e25dccf894ead0fed436))

## [0.91.0](https://github.com/sqlstack-io/sqlload/compare/v0.90.0...v0.91.0) (2026-12-03)


### ⚠ BREAKING CHANGES

* load into the names a table already has ([#401](https://github.com/sqlstack-io/sqlload/issues/401))

### Features

* load into the names a table already has ([#401](https://github.com/sqlstack-io/sqlload/issues/401)) ([34614ac](https://github.com/sqlstack-io/sqlload/commit/34614ac04f3a88a5ee0372c01520f3b0f648b566))


### Bug Fixes

* keep a table's existing names when --reload rebuilds it ([#402](https://github.com/sqlstack-io/sqlload/issues/402)) ([e0204a4](https://github.com/sqlstack-io/sqlload/commit/e0204a408975427db1fb44b7584d48f0501fabe8))
* **website:** let the homepage step list scroll with its step ([#400](https://github.com/sqlstack-io/sqlload/issues/400)) ([0c052c0](https://github.com/sqlstack-io/sqlload/commit/0c052c0268fc0a8ac4adb16aec90adeb6ec5d273))
* **website:** set the homepage byline in Space Grotesk ([#398](https://github.com/sqlstack-io/sqlload/issues/398)) ([cc0742a](https://github.com/sqlstack-io/sqlload/commit/cc0742af0216d49d29413597e44f97aba1b5ce7e))


### Documentation

* move Moving from dlt into Getting Started in the sidebar ([#399](https://github.com/sqlstack-io/sqlload/issues/399)) ([be607f1](https://github.com/sqlstack-io/sqlload/commit/be607f1e773012bbee32aeb35dbbebef4d2c2377))
* split files/python source pages and add style CI guard ([#397](https://github.com/sqlstack-io/sqlload/issues/397)) ([e075cd1](https://github.com/sqlstack-io/sqlload/commit/e075cd175918191be511128c71d9cbdeaafcc6fa))
* **website:** knock the hero discs on click, and set their labels in Space Grotesk ([#395](https://github.com/sqlstack-io/sqlload/issues/395)) ([b69dd8c](https://github.com/sqlstack-io/sqlload/commit/b69dd8cd643c861170b879a7ee2e62ba86478faa))
* **website:** pick the hero output from the SQLLoad mark ([#393](https://github.com/sqlstack-io/sqlload/issues/393)) ([9e2f6b4](https://github.com/sqlstack-io/sqlload/commit/9e2f6b4fb7c0a2d682be41834dcb9959199e4c16))
* **website:** restyle the docs and move search to the header ([#396](https://github.com/sqlstack-io/sqlload/issues/396)) ([1127ac8](https://github.com/sqlstack-io/sqlload/commit/1127ac857fdac2e84e4a4979e1d80ecc9733c479))

## [0.90.0](https://github.com/sqlstack-io/sqlload/compare/v0.89.2...v0.90.0) (2026-12-01)


### ⚠ BREAKING CHANGES

* **python:** a Python table's columns, mask or parse key that is one field's source name and another field's loaded name fails the load instead of applying to the field of that source name. Write it as the other name of the field you mean, or tell the fields apart with rename. A key that is neither name of any field, such as Email for a field that arrives as email, fails with the nearest name instead of applying through naming's spelling of it.

### Bug Fixes

* **python:** match declared keys to a field by its source or loaded name, and fail when a key names two ([59329ca](https://github.com/sqlstack-io/sqlload/commit/59329ca78f37b484868afa9ca4dbcb70c529363c))

## [0.89.2](https://github.com/sqlstack-io/sqlload/compare/v0.89.1...v0.89.2) (2026-11-29)


### Bug Fixes

* **plan:** say batch windows as a count of days, hours or minutes ([#386](https://github.com/sqlstack-io/sqlload/issues/386)) ([514ed37](https://github.com/sqlstack-io/sqlload/commit/514ed3709be87de8593c38221b644712c932bf15))


### Documentation

* shorten the CLI, guide, Kafka and overview pages ([#385](https://github.com/sqlstack-io/sqlload/issues/385)) ([6f4d95f](https://github.com/sqlstack-io/sqlload/commit/6f4d95ffc8c46623cc31146a9da980f724fe3250))
* shorten the concept pages and the sqlload.toml reference ([#383](https://github.com/sqlstack-io/sqlload/issues/383)) ([300cea9](https://github.com/sqlstack-io/sqlload/commit/300cea98be4433309e5dd2d5842e250de3c84d8f))
* shorten the source and target pages ([#384](https://github.com/sqlstack-io/sqlload/issues/384)) ([9a443b0](https://github.com/sqlstack-io/sqlload/commit/9a443b0b6ed24d4fdadd2f64c447da6fe5636a06))
* **website:** calmer homepage copy ([#381](https://github.com/sqlstack-io/sqlload/issues/381)) ([0fabeb0](https://github.com/sqlstack-io/sqlload/commit/0fabeb04daa2df7a44231a871d79c3da595cd923))
* **website:** simpler dark social card ([#379](https://github.com/sqlstack-io/sqlload/issues/379)) ([3be4915](https://github.com/sqlstack-io/sqlload/commit/3be4915bd354b81b0442a7e62eef285bbce3dbf7))
* **website:** version the homepage stylesheet link ([#382](https://github.com/sqlstack-io/sqlload/issues/382)) ([5af8ced](https://github.com/sqlstack-io/sqlload/commit/5af8ceda331a1c715ea9bf665bc13c10dfb338e9))

## [0.89.1](https://github.com/sqlstack-io/sqlload/compare/v0.89.0...v0.89.1) (2026-11-27)


### Bug Fixes

* **clickhouse:** carry out publish steps on a caller's ClickHouse session ([#378](https://github.com/sqlstack-io/sqlload/issues/378)) ([fff0a61](https://github.com/sqlstack-io/sqlload/commit/fff0a6147615439458816d311198e7889dd9b59c))
* put Kafka support behind an optional kafka feature ([#376](https://github.com/sqlstack-io/sqlload/issues/376)) ([304ff9c](https://github.com/sqlstack-io/sqlload/commit/304ff9c18a5bbe69301ee56d2b075073984c83bd))

## [0.89.0](https://github.com/sqlstack-io/sqlload/compare/v0.88.0...v0.89.0) (2026-11-27)


### ⚠ BREAKING CHANGES

* **bigquery:** a BigQuery table whose config sets `partition_by`, `cluster_by` or `require_partition_filter`, and whose live layout differs, fails at `plan` until it is loaded with `--reload` or the config matches. The layout-refusal message on other targets names ClickHouse and BigQuery.

### Features

* **bigquery:** partition and cluster tables ([d2056a3](https://github.com/sqlstack-io/sqlload/commit/d2056a3ef4338b6a3f825320f96f181e047806d5))

## [0.88.0](https://github.com/sqlstack-io/sqlload/compare/v0.87.0...v0.88.0) (2026-11-27)


### Features

* **bigquery:** sign in without a key ([#372](https://github.com/sqlstack-io/sqlload/issues/372)) ([9998d2c](https://github.com/sqlstack-io/sqlload/commit/9998d2c4e9a3201bf584c9c8fe79f381a665c8f5))

## [0.87.0](https://github.com/sqlstack-io/sqlload/compare/v0.86.0...v0.87.0) (2026-11-27)


### Features

* accept a warehouse's own type name when every destination reads it alike ([#370](https://github.com/sqlstack-io/sqlload/issues/370)) ([9171cb3](https://github.com/sqlstack-io/sqlload/commit/9171cb3155658fe741fe12047e6460b8cd332528))

## [0.86.0](https://github.com/sqlstack-io/sqlload/compare/v0.85.0...v0.86.0) (2026-11-26)


### ⚠ BREAKING CHANGES

* PythonSource, TableRead and ProjectConfig are #[non_exhaustive]; build PythonSource and TableRead with their new constructors.

### Features

* publish the Python host as the sqlload-python-host crate ([#368](https://github.com/sqlstack-io/sqlload/issues/368)) ([a67c058](https://github.com/sqlstack-io/sqlload/commit/a67c058dc2b6aa74aca03505826260010a3349a6))

## [0.85.0](https://github.com/sqlstack-io/sqlload/compare/v0.84.0...v0.85.0) (2026-11-26)


### ⚠ BREAKING CHANGES

* load through a connection the caller owns, and move the request-describing Python API into sqlload-api ([#366](https://github.com/sqlstack-io/sqlload/issues/366))

### Features

* load through a connection the caller owns, and move the request-describing Python API into sqlload-api ([#366](https://github.com/sqlstack-io/sqlload/issues/366)) ([1ccba3e](https://github.com/sqlstack-io/sqlload/commit/1ccba3e7e1d3a413c603d38460935b1e528da500))

## [0.84.0](https://github.com/sqlstack-io/sqlload/compare/v0.83.0...v0.84.0) (2026-11-26)


### ⚠ BREAKING CHANGES

* **loader:** under on_schema_change = "fail", a JSON or CSV files table that pins a key no sampled file holds (one only older files have) now fails plan; before, plan only noted it. Parquet tables with such a pin, which failed plan under every setting, now load it as NULL unless on_schema_change = "fail".

### Features

* **loader:** declared columns missing from the data follow on_schema_change ([#364](https://github.com/sqlstack-io/sqlload/issues/364)) ([7509c0d](https://github.com/sqlstack-io/sqlload/commit/7509c0dbdc6787b9aa14ff74fcd7f01a32acd505))

## [0.83.0](https://github.com/sqlstack-io/sqlload/compare/v0.82.0...v0.83.0) (2026-11-20)


### ⚠ BREAKING CHANGES

* **project:** a source's `schema` key is now `destination_schema`, in sqlload.toml and in `sl.source(...)`. A source that still sets `schema` fails `plan` with a message naming the new key; the schema tables are read from is still chosen by `include`.

### Features

* **loader:** create a new staged Python table at its first commit, with SQLLoad's columns last ([4ace960](https://github.com/sqlstack-io/sqlload/commit/4ace96071fcab7dbc8615f01c84ba5709d4b6fa3))
* **project:** rename a source's schema key to destination_schema ([4ace960](https://github.com/sqlstack-io/sqlload/commit/4ace96071fcab7dbc8615f01c84ba5709d4b6fa3))

## [0.82.0](https://github.com/sqlstack-io/sqlload/compare/v0.81.0...v0.82.0) (2026-11-20)


### Features

* **motherduck:** stage chunks in S3 or GCS with load_method = external_stage ([1520a43](https://github.com/sqlstack-io/sqlload/commit/1520a430a898a2b5dca2e7361e7c59cb804cd028))


### Performance Improvements

* **loader:** merge small pages into row-group chunks and write zstd bridge Parquet ([1520a43](https://github.com/sqlstack-io/sqlload/commit/1520a430a898a2b5dca2e7361e7c59cb804cd028))
* **motherduck:** load each chunk with COPY, VARIANT columns typed JSON in the file ([1520a43](https://github.com/sqlstack-io/sqlload/commit/1520a430a898a2b5dca2e7361e7c59cb804cd028))


### Documentation

* **website:** size the home page terminal to its tallest tab ([#359](https://github.com/sqlstack-io/sqlload/issues/359)) ([1129d38](https://github.com/sqlstack-io/sqlload/commit/1129d38d45846d83b6a6615eefcbb4985ed101c9))

## [0.81.0](https://github.com/sqlstack-io/sqlload/compare/v0.80.0...v0.81.0) (2026-11-20)


### ⚠ BREAKING CHANGES

* **plan:** plan no longer fails a table that has no description, and contract generate --write no longer refuses such a table.
* **files:** a failing file rolls back every file of its commit, and a run record of a files merge or delete_insert by replace_key lists all the files of its commit. Excluding _sqlload_source_row no longer makes a files merge refuse repeated keys or newest_by.

### Features

* **files:** merge and delete_insert by replace_key commit many files at once ([938fabd](https://github.com/sqlstack-io/sqlload/commit/938fabda4f10c17ebe7c22e5b6019f04bdf5bb31))
* **http:** sl.page_number(page_size=N) ends at a short page ([938fabd](https://github.com/sqlstack-io/sqlload/commit/938fabda4f10c17ebe7c22e5b6019f04bdf5bb31))
* **plan:** table descriptions are optional ([938fabd](https://github.com/sqlstack-io/sqlload/commit/938fabda4f10c17ebe7c22e5b6019f04bdf5bb31))

## [0.80.0](https://github.com/sqlstack-io/sqlload/compare/v0.79.0...v0.80.0) (2026-11-19)


### ⚠ BREAKING CHANGES

* **http:** `sl.http()` no longer takes `auth`, `rate_limit` or `retries`; passing one fails, naming the key to set on the connection in sqlload.toml. `sl.bearer`, `sl.api_key`, `sl.basic` and the `sl.oauth2_*` helpers are removed: set `auth = { kind = "..." }` on the connection instead.

### Features

* **bigquery:** BigQuery selects a BigQuery source's rows itself on the same connection ([#354](https://github.com/sqlstack-io/sqlload/issues/354)) ([4a43cd5](https://github.com/sqlstack-io/sqlload/commit/4a43cd54b393d92c11aecfd765bed3f3134ef93d))
* **http:** auth, rate_limit, max_in_flight and retries on the http connection ([04c5b2b](https://github.com/sqlstack-io/sqlload/commit/04c5b2bf1f6ab9903cc9ddb82e1410c06729be3f))

## [0.79.0](https://github.com/sqlstack-io/sqlload/compare/v0.78.0...v0.79.0) (2026-11-19)


### Features

* **bigquery:** BigQuery loads Parquet in GCS itself on tables that exclude _sqlload_source_row ([#352](https://github.com/sqlstack-io/sqlload/issues/352)) ([9950812](https://github.com/sqlstack-io/sqlload/commit/9950812dcbcf4cd271471b62e3482797fcb60d08))

## [0.78.0](https://github.com/sqlstack-io/sqlload/compare/v0.77.1...v0.78.0) (2026-11-19)


### Features

* **gcs:** Google Cloud Storage files sources and targets, read directly by DuckDB and MotherDuck ([#350](https://github.com/sqlstack-io/sqlload/issues/350)) ([757ec17](https://github.com/sqlstack-io/sqlload/commit/757ec178996bee9961d8e58e3e6d6f54826955f2))

## [0.77.1](https://github.com/sqlstack-io/sqlload/compare/v0.77.0...v0.77.1) (2026-11-19)


### Performance Improvements

* **http:** reuse connections across cursor windows and ramp up read_ahead ([#348](https://github.com/sqlstack-io/sqlload/issues/348)) ([ab0ac82](https://github.com/sqlstack-io/sqlload/commit/ab0ac82b005e95fe2054f5573ad6066986201a31))

## [0.77.0](https://github.com/sqlstack-io/sqlload/compare/v0.76.0...v0.77.0) (2026-11-18)


### ⚠ BREAKING CHANGES

* **snowflake:** a Snowflake S3 unload into Databricks that no external location covers now fails `plan` with the fix, instead of loading through SQLLoad. A Snowflake table read through an unload is limited to 32,767 cursor windows.

### Features

* **snowflake:** Databricks and ClickHouse read a Snowflake S3 unload themselves ([#346](https://github.com/sqlstack-io/sqlload/issues/346)) ([fac8e30](https://github.com/sqlstack-io/sqlload/commit/fac8e301f3a43197f3c77fefe7f56b8f52b5a504))

## [0.76.0](https://github.com/sqlstack-io/sqlload/compare/v0.75.0...v0.76.0) (2026-11-18)


### ⚠ BREAKING CHANGES

* **motherduck:** Parquet files in S3 that MotherDuck's servers can't read now fail plan for a MotherDuck target, naming the bucket and the fix; they no longer load through SQLLoad.

### Features

* **motherduck:** read Parquet files in S3 on MotherDuck's servers ([#344](https://github.com/sqlstack-io/sqlload/issues/344)) ([4cab9f2](https://github.com/sqlstack-io/sqlload/commit/4cab9f2f24b6cab7785c9dfa795fb2c50ac3e1f4))

## [0.75.0](https://github.com/sqlstack-io/sqlload/compare/v0.74.0...v0.75.0) (2026-11-18)


### ⚠ BREAKING CHANGES

* **databricks:** Parquet files in S3 that no Unity Catalog external location covers now fail plan for a Databricks target, naming the folder and the external location and READ FILES grant to add; they no longer load through SQLLoad and the volume.

### Features

* **databricks:** copy Parquet files in S3 where they lie through a Unity Catalog external location ([#341](https://github.com/sqlstack-io/sqlload/issues/341)) ([ba568dd](https://github.com/sqlstack-io/sqlload/commit/ba568dda2eb4b1514ec26965ceb06bc5a31fe9d5))


### Documentation

* link the SQLLoad Discord from the README and the website ([#342](https://github.com/sqlstack-io/sqlload/issues/342)) ([4a5c432](https://github.com/sqlstack-io/sqlload/commit/4a5c43289fb3f2e5703f37293d7a2e7151efd62b))

## [0.74.0](https://github.com/sqlstack-io/sqlload/compare/v0.73.0...v0.74.0) (2026-11-18)


### Features

* **files:** on_overlapping_files = "last_wins" lets a later file replace values an earlier one holds ([#339](https://github.com/sqlstack-io/sqlload/issues/339)) ([cc0f325](https://github.com/sqlstack-io/sqlload/commit/cc0f32588cf3132a152a1c3ae8489cdc95c5644a))

## [0.73.0](https://github.com/sqlstack-io/sqlload/compare/v0.72.1...v0.73.0) (2026-11-18)


### Features

* **snowflake:** load a Snowflake source into Snowflake without rows passing through SQLLoad ([#337](https://github.com/sqlstack-io/sqlload/issues/337)) ([7dc9852](https://github.com/sqlstack-io/sqlload/commit/7dc98524ae0caa8956bf0f04a6bac0a8c0d75396))


### Documentation

* README around exact types, loud failures and bounded memory, with a re-recorded demo ([#336](https://github.com/sqlstack-io/sqlload/issues/336)) ([5661a2f](https://github.com/sqlstack-io/sqlload/commit/5661a2f0a6dfa340c1a8603ba39c290bd3098aae))

## [0.72.1](https://github.com/sqlstack-io/sqlload/compare/v0.72.0...v0.72.1) (2026-11-18)


### Bug Fixes

* **files:** name the fixes when two files of a folder hold one replace_key value ([#334](https://github.com/sqlstack-io/sqlload/issues/334)) ([be4b739](https://github.com/sqlstack-io/sqlload/commit/be4b7394691ad2089ee61295dbf75fcb1466a62e))

## [0.72.0](https://github.com/sqlstack-io/sqlload/compare/v0.71.1...v0.72.0) (2026-11-18)


### Features

* read DuckDB files and MotherDuck databases as sources ([#330](https://github.com/sqlstack-io/sqlload/issues/330)) ([0be3344](https://github.com/sqlstack-io/sqlload/commit/0be33447b0772833db7f377bc1e6b6c9201f180a))


### Documentation

* match the READMEs' speed section to the home page ([#331](https://github.com/sqlstack-io/sqlload/issues/331)) ([d8a0a0c](https://github.com/sqlstack-io/sqlload/commit/d8a0a0c812ce2c3f7ce8a69677fb83bcf4bbbac8))

## [0.71.1](https://github.com/sqlstack-io/sqlload/compare/v0.71.0...v0.71.1) (2026-11-18)


### Documentation

* **bench:** publish Parquet in S3 into Snowflake at 100M rows, with peak memory on the home page ([#328](https://github.com/sqlstack-io/sqlload/issues/328)) ([9e98514](https://github.com/sqlstack-io/sqlload/commit/9e985147dab8cd266225262a0d2edeeb0ad611a1))

## [0.71.0](https://github.com/sqlstack-io/sqlload/compare/v0.70.4...v0.71.0) (2026-11-18)


### ⚠ BREAKING CHANGES

* **plan:** a project that pins a type narrower than a loaded table's column, or a widening type that doesn't hold every value of the column, now fails `plan` and `load` for that table until the pin is changed or the table rebuilt.

### Bug Fixes

* **plan:** refuse a column pin narrower than the table's column ([#325](https://github.com/sqlstack-io/sqlload/issues/325)) ([885ad93](https://github.com/sqlstack-io/sqlload/commit/885ad93b45908719b4b919c64a342d8e8429188a))


### Documentation

* **site:** retitle the home page's problem section ([#326](https://github.com/sqlstack-io/sqlload/issues/326)) ([f39a757](https://github.com/sqlstack-io/sqlload/commit/f39a75739ae78b4c5e8f9121c38e0c8a9f8787e4))

## [0.70.4](https://github.com/sqlstack-io/sqlload/compare/v0.70.3...v0.70.4) (2026-11-18)


### Documentation

* home page hero with tabs of real sqlload output ([#321](https://github.com/sqlstack-io/sqlload/issues/321)) ([479d475](https://github.com/sqlstack-io/sqlload/commit/479d4756eaa83ceacb0a0ee2fd7588635e435961))
* lead the README with the home page's message and its systems table ([#324](https://github.com/sqlstack-io/sqlload/issues/324)) ([cdf989a](https://github.com/sqlstack-io/sqlload/commit/cdf989aaa361a78fdf0b37592546764f0a80964a))

## [0.70.3](https://github.com/sqlstack-io/sqlload/compare/v0.70.2...v0.70.3) (2026-11-18)


### Bug Fixes

* **cli:** name every warehouse the exporter writes to in tables --help ([#316](https://github.com/sqlstack-io/sqlload/issues/316)) ([8f196eb](https://github.com/sqlstack-io/sqlload/commit/8f196eb7f9abc1add1e6516f8daeec9f048e0749))


### Documentation

* print the home page plan example's error reason on one line ([#320](https://github.com/sqlstack-io/sqlload/issues/320)) ([e004d4e](https://github.com/sqlstack-io/sqlload/commit/e004d4edf9dff61f719f49146ce3d80e13f9170f))

## [0.70.2](https://github.com/sqlstack-io/sqlload/compare/v0.70.1...v0.70.2) (2026-11-18)


### Documentation

* show table notes as small print ([#318](https://github.com/sqlstack-io/sqlload/issues/318)) ([a50e832](https://github.com/sqlstack-io/sqlload/commit/a50e83220aea285e851571a291d3db849b1a0730))

## [0.70.1](https://github.com/sqlstack-io/sqlload/compare/v0.70.0...v0.70.1) (2026-11-18)


### Documentation

* bring the docs up to date with main, and mark BigQuery and Databricks beta ([#314](https://github.com/sqlstack-io/sqlload/issues/314)) ([c57fab0](https://github.com/sqlstack-io/sqlload/commit/c57fab0bc6360e63f6ace142d7a7483ac77283ad))

## [0.70.0](https://github.com/sqlstack-io/sqlload/compare/v0.69.1...v0.70.0) (2026-11-18)


### Features

* **loader:** memory_limit = "off" runs without a budget, keeping DuckDB's row-group check against its own memory_limit ([e8c44f3](https://github.com/sqlstack-io/sqlload/commit/e8c44f38a475a2c593c4ff2bba7481babf52975c))
* **loader:** the memory watchdog stops the whole run at 95% when no table can be stopped ([e8c44f3](https://github.com/sqlstack-io/sqlload/commit/e8c44f38a475a2c593c4ff2bba7481babf52975c))

## [0.69.1](https://github.com/sqlstack-io/sqlload/compare/v0.69.0...v0.69.1) (2026-11-18)


### Bug Fixes

* **loader:** check newest_by against what each target can order, and in Python tables ([#309](https://github.com/sqlstack-io/sqlload/issues/309)) ([c824cf2](https://github.com/sqlstack-io/sqlload/commit/c824cf24fba05716548f60a52e092aa1dc3cf8e1))

## [0.69.0](https://github.com/sqlstack-io/sqlload/compare/v0.68.0...v0.69.0) (2026-11-18)


### Features

* **exporter:** export Kafka topics to BigQuery ([#300](https://github.com/sqlstack-io/sqlload/issues/300)) ([c001276](https://github.com/sqlstack-io/sqlload/commit/c0012765e4baa0b46bd79d157115967793a9c5ab))


### Bug Fixes

* **loader:** load stops before writing when the memory budget holds no table ([#307](https://github.com/sqlstack-io/sqlload/issues/307)) ([8c85c26](https://github.com/sqlstack-io/sqlload/commit/8c85c262f0383defddaed963e5628b70bd8e7346))

## [0.68.0](https://github.com/sqlstack-io/sqlload/compare/v0.67.0...v0.68.0) (2026-11-18)


### ⚠ BREAKING CHANGES

* **loader:** a run stays under one memory budget (memory_limit or --memory-limit, else 80% of a container's or Windows job object's limit, else 50% of the machine's memory), and plan fails when the budget can't hold one table; plan -v shows the budget on a memory line, which plain plan shows only when it asks for something, and plan no longer prints DuckDB's memory note per table. DuckDB and MotherDuck targets open with a memory_limit and thread count from the budget and without automatic checkpoints, and commit large rows in pieces. An ODBC source's default fetch buffer is at most a quarter of each table's share of the budget, and its plan warning compares each fetch with that share. A merge with newest_by cut into pieces counts the older rows it skips per piece, so the "older rows skipped" count can differ from one whole commit's. A merge that refuses repeated keys (on_duplicate_keys = "fail") and a table with checks it doesn't rebuild aren't cut into pieces, and stop, naming the memory_limit they need, when one commit's large values don't fit DuckDB's share. Every append into DuckDB or MotherDuck under a budget creates an _sqlload_unfinished table beside _sqlload_runs.

### Features

* **loader:** one memory budget per run, DuckDB commits in pieces, and a memory watchdog ([3437106](https://github.com/sqlstack-io/sqlload/commit/3437106088227628a9c025ebc05d2c832dc9f013))

## [0.67.0](https://github.com/sqlstack-io/sqlload/compare/v0.66.0...v0.67.0) (2026-11-17)


### ⚠ BREAKING CHANGES

* **loader:** a unique_key, replace_key, cursor_column or newest_by that names a column in neither its source spelling nor its loaded name, including in another case, now fails plan with the nearest column; use the spelling it suggests.

### Bug Fixes

* **loader:** a table whose column names were numbered loads again beside other table overrides ([#302](https://github.com/sqlstack-io/sqlload/issues/302)) ([8481e06](https://github.com/sqlstack-io/sqlload/commit/8481e0606a066e8c6fea789ea0abeecda62e8d9c))
* **loader:** plan checks the columns table settings name, and a load with plan errors no longer reads as completed ([#303](https://github.com/sqlstack-io/sqlload/issues/303)) ([fd20aec](https://github.com/sqlstack-io/sqlload/commit/fd20aec2a1c520f2f8ff53274f792c5f6d3075e5))

## [0.66.0](https://github.com/sqlstack-io/sqlload/compare/v0.65.0...v0.66.0) (2026-11-17)


### ⚠ BREAKING CHANGES

* **exporter:** staging.s3.auto_ingest needs destination.warehouse, which runs the COPY_HISTORY check; plan refuses the configuration without it. Add a warehouse, ideally a dedicated X-Small with a 60-second AUTO_SUSPEND.

### Features

* **cli:** sqlload playground, and a quickstart whose output comes from real runs ([#297](https://github.com/sqlstack-io/sqlload/issues/297)) ([91728f0](https://github.com/sqlstack-io/sqlload/commit/91728f08459336cf26b32b57b0fbe725bf1071d8))
* **exporter:** export Kafka topics to Databricks ([#299](https://github.com/sqlstack-io/sqlload/issues/299)) ([b389528](https://github.com/sqlstack-io/sqlload/commit/b389528ed47b2ffd043cd0ddf7f3208ce3990b4d))


### Bug Fixes

* **exporter:** name staged files after the exporter's run, so a replay after DELETE, a re-created table or a consumer group reset can no longer be skipped as already loaded while its offsets are committed (Snowflake COPY, Snowpipe insertFiles and auto-ingest, Databricks COPY INTO), and deployments sharing a bucket path no longer overwrite each other's files ([8f091d4](https://github.com/sqlstack-io/sqlload/commit/8f091d42e65daf0d1aae51b05ef2641694e5c9ea))
* **exporter:** Snowpipe auto-ingest commits offsets only once COPY_HISTORY shows the files loaded, instead of when the upload succeeds ([8f091d4](https://github.com/sqlstack-io/sqlload/commit/8f091d42e65daf0d1aae51b05ef2641694e5c9ea))

## [0.65.0](https://github.com/sqlstack-io/sqlload/compare/v0.64.0...v0.65.0) (2026-11-17)


### Features

* **load:** batch_concurrency reads several batch_size windows of a Postgres table at once, over connections sharing one snapshot, and commits them in window order ([53514f7](https://github.com/sqlstack-io/sqlload/commit/53514f7b8f155b5f64dc848257d1aa0ad5fecebb))


### Bug Fixes

* **files:** cursor_start reaches a files target's cursor windows as cursor text, so batch_size windows on a timestamp cursor plan with a {cursor:date} path ([53514f7](https://github.com/sqlstack-io/sqlload/commit/53514f7b8f155b5f64dc848257d1aa0ad5fecebb))

## [0.64.0](https://github.com/sqlstack-io/sqlload/compare/v0.63.1...v0.64.0) (2026-11-17)


### Features

* **databricks:** a databricks connection that only a source uses needs no volume ([ac8dc4b](https://github.com/sqlstack-io/sqlload/commit/ac8dc4bcfaa6c87b0e1352aef7884eb9aa1e47a2))
* **databricks:** read Databricks tables, views and queries as a source, as Arrow through the Statement Execution API ([ac8dc4b](https://github.com/sqlstack-io/sqlload/commit/ac8dc4bcfaa6c87b0e1352aef7884eb9aa1e47a2))

## [0.63.1](https://github.com/sqlstack-io/sqlload/compare/v0.63.0...v0.63.1) (2026-11-17)


### Bug Fixes

* **s3:** an empty AWS_ENDPOINT or AWS_REGION now counts as unset everywhere ([#292](https://github.com/sqlstack-io/sqlload/issues/292)) ([9c2113e](https://github.com/sqlstack-io/sqlload/commit/9c2113e198a720a1289a7ad7463ceb390fba210a))

## [0.63.0](https://github.com/sqlstack-io/sqlload/compare/v0.62.0...v0.63.0) (2026-11-17)


### ⚠ BREAKING CHANGES

* **files:** every process that writes a local files table must be on 0.63.0 or later, as an earlier release can still swap in a stale table.

### Bug Fixes

* **files:** a local replace or --reload stalled past its lease can no longer swap in a table missing rows ([486d778](https://github.com/sqlstack-io/sqlload/commit/486d77896429e62024081e348ffe6b03f3ec5eec))

## [0.62.0](https://github.com/sqlstack-io/sqlload/compare/v0.61.0...v0.62.0) (2026-11-17)


### ⚠ BREAKING CHANGES

* **files:** files targets record how each commit ended in _sqlload/decided/, which earlier releases ignore: their loads can undo a repair this release decided, deleting rows. Upgrade every process that writes a files table to 0.62.0 or later before any of them loads it again, and don't load it with an earlier release afterwards.

### Bug Fixes

* **files:** a load that stalled after its lease check can no longer commit over another load's repair and delete a partition's files ([dba6e21](https://github.com/sqlstack-io/sqlload/commit/dba6e211e65dcc4ace6a890392e8af56659f3966))

## [0.61.0](https://github.com/sqlstack-io/sqlload/compare/v0.60.0...v0.61.0) (2026-11-17)


### ⚠ BREAKING CHANGES

* **files:** files-target records of loaded source files use a new format. A plan or load that finds a record written by an earlier release blocks the table and names --reload, which rewrites its files and records.

### Features

* **files:** files-target records group loaded source files by partition, merge once a table has many, and stop a load planned before another committed ([c88fc08](https://github.com/sqlstack-io/sqlload/commit/c88fc08ee4eddcdcdd21cb5b0497b93f2cbc6800))


### Bug Fixes

* **files:** a load that lost its lease can no longer have files it stores after repair count as written ([c88fc08](https://github.com/sqlstack-io/sqlload/commit/c88fc08ee4eddcdcdd21cb5b0497b93f2cbc6800))

## [0.60.0](https://github.com/sqlstack-io/sqlload/compare/v0.59.0...v0.60.0) (2026-11-16)


### ⚠ BREAKING CHANGES

* **clickhouse:** on ClickHouse, a merge or append read in windows or cursor order commits at the end of its run instead of after each window or batch, and a merge also commits every 10 million waiting rows. A stopped run publishes nothing after its last commit point, and the next run reads those rows again; split long backfills with --end-cursor.

### Features

* **clickhouse:** publish a merge or append read in windows or cursor order once per run, a merge also every 10 million rows ([aa07ba3](https://github.com/sqlstack-io/sqlload/commit/aa07ba3302c0036b756f65ec9ab6c79c2c1e2d11))


### Performance Improvements

* **clickhouse:** fill a partitioned replace or --reload through one sorted insert, so a large first load makes about one part per partition ([aa07ba3](https://github.com/sqlstack-io/sqlload/commit/aa07ba3302c0036b756f65ec9ab6c79c2c1e2d11))


### Documentation

* **databricks:** ODBC, BigQuery and SFTP sources into Databricks tested live ([#281](https://github.com/sqlstack-io/sqlload/issues/281)) ([7f0d6d8](https://github.com/sqlstack-io/sqlload/commit/7f0d6d88e199ad68427c5854020043841a045171))

## [0.59.0](https://github.com/sqlstack-io/sqlload/compare/v0.58.0...v0.59.0) (2026-11-16)


### Features

* **bigquery:** BigQuery target out of preview, with deletes and deletes_from ([45cc570](https://github.com/sqlstack-io/sqlload/commit/45cc570c4821935e26bdde387fecbc57a95c1d9d))
* **databricks:** deletes and deletes_from load into Databricks ([45cc570](https://github.com/sqlstack-io/sqlload/commit/45cc570c4821935e26bdde387fecbc57a95c1d9d))


### Bug Fixes

* **bigquery:** replace and rebuilds keep NUMERIC(p,s) and STRING(n) column parameters ([45cc570](https://github.com/sqlstack-io/sqlload/commit/45cc570c4821935e26bdde387fecbc57a95c1d9d))

## [0.58.0](https://github.com/sqlstack-io/sqlload/compare/v0.57.0...v0.58.0) (2026-11-16)


### ⚠ BREAKING CHANGES

* **cli:** sqlload plan, and the plan summary load and apply print, show only the lines a table has of its own or that ask for action. Use plan -v for the previous output. The closing line no longer counts selected tables.

### Features

* **cli:** plan shows each table's own lines grouped by source; -v shows every line ([5c13a38](https://github.com/sqlstack-io/sqlload/commit/5c13a3892a9e40659117ac70ffc7d5e9ec17783e))

## [0.57.0](https://github.com/sqlstack-io/sqlload/compare/v0.56.0...v0.57.0) (2026-11-16)


### Features

* **motherduck:** mark deleted rows with deletes and deletes_from on MotherDuck ([32b17cc](https://github.com/sqlstack-io/sqlload/commit/32b17cc57d96a72ecc6ad422de4ca50fdfd69d94))

## [0.56.0](https://github.com/sqlstack-io/sqlload/compare/v0.55.0...v0.56.0) (2026-11-16)


### Features

* **snowflake:** mark deleted rows with deletes and deletes_from on Snowflake ([1eb5bc3](https://github.com/sqlstack-io/sqlload/commit/1eb5bc32578684a1114411dd44b8c11b4d76f270))


### Bug Fixes

* **files:** say a files source into a files target reads from the newest maximum, as it does ([1eb5bc3](https://github.com/sqlstack-io/sqlload/commit/1eb5bc32578684a1114411dd44b8c11b4d76f270))
* **postgres_cdc:** wait for a stopped load's session to release the slot ([1eb5bc3](https://github.com/sqlstack-io/sqlload/commit/1eb5bc32578684a1114411dd44b8c11b4d76f270))
* **python:** keep everything a run writes to stdout off the --json document ([1eb5bc3](https://github.com/sqlstack-io/sqlload/commit/1eb5bc32578684a1114411dd44b8c11b4d76f270))


### Documentation

* what SQLLoad loads, ODBC databases by name, every files format, Kafka, and ClickHouse out of preview ([#272](https://github.com/sqlstack-io/sqlload/issues/272)) ([aa6e839](https://github.com/sqlstack-io/sqlload/commit/aa6e839d763c4490b863d7b3a6827add4df5306b))

## [0.55.0](https://github.com/sqlstack-io/sqlload/compare/v0.54.0...v0.55.0) (2026-11-16)


### ⚠ BREAKING CHANGES

* **loader:** deletes and deletes_from fail plan on MotherDuck, Snowflake, Databricks, BigQuery, ClickHouse and files targets. The tombstone table loads by delete_insert instead of append. A tombstone cursor of a different kind from the table's cursor fails plan.
* **files:** on S3 and SFTP, on_empty = "skip" fails a table that has never loaded when its folder holds no files.
* **http:** key_path on a request that fills more than one placeholder fails plan. Rebuilt rows create their columns in the API's key order rather than alphabetically.
* **python:** a dict-row column of bytes values is created as binary instead of text, holding the bytes rather than their Python repr; in a text column they are base64. A table loaded before needs --reload, or columns = { name = "text" }.

### Features

* **loader:** refuse deletes on targets whose mark statements haven't run, read late tombstones with deletes_from lookback, and compare tombstone cursor types ([1aa31ca](https://github.com/sqlstack-io/sqlload/commit/1aa31cae7e61ddb120fee7dd3b56b8239e660a13))
* **postgres:** name the unique indexes of a table without a primary key when unique_key = "{primary_key}" fails ([1aa31ca](https://github.com/sqlstack-io/sqlload/commit/1aa31cae7e61ddb120fee7dd3b56b8239e660a13))


### Bug Fixes

* **files:** refuse an empty S3 or SFTP folder under on_empty = "skip" until its table exists ([1aa31ca](https://github.com/sqlstack-io/sqlload/commit/1aa31cae7e61ddb120fee7dd3b56b8239e660a13))
* **http:** count list indexes from the end in select and pointers, keep rebuilt rows in the API's key order, and refuse key_path over several placeholders ([1aa31ca](https://github.com/sqlstack-io/sqlload/commit/1aa31cae7e61ddb120fee7dd3b56b8239e660a13))
* **python:** load bytes values in dict rows as binary ([1aa31ca](https://github.com/sqlstack-io/sqlload/commit/1aa31cae7e61ddb120fee7dd3b56b8239e660a13))


### Documentation

* show measured paging speed with and without read_ahead ([1aa31ca](https://github.com/sqlstack-io/sqlload/commit/1aa31cae7e61ddb120fee7dd3b56b8239e660a13))

## [0.54.0](https://github.com/sqlstack-io/sqlload/compare/v0.53.0...v0.54.0) (2026-11-16)


### ⚠ BREAKING CHANGES

* **files:** Google Sheets tables gain a _sqlload_source_row column, and a header column of that name fails plan. A Sheets cell holding an empty text loads as NULL and no longer makes its column text.
* **files:** delete_insert tables on a partition cursor that hold rows loaded before _sqlload_source_version was recorded fail on a below-range file until rebuilt with --reload, and a new file below the range now fails when the table holds files of its partition that were removed from the folder.
* **loader:** dedup_sort is removed; use newest_by = "column" (a higher value is newer). A merge with newest_by no longer overwrites a loaded row with an older staged one.
* **python:** NaN and infinite floats in dict rows no longer load as NULL. They load as floats, or fail the table where the column can't hold them; set on_nonfinite = "null" to load them as NULL.
* **files:** text after a closing quote now fails the file instead of loading a misread value, and CSV files read as latin-1, cp1252 or iso-8859-15 whose bytes say they are UTF-8 or cp1252 fail unless encoding_check = false. Such files no longer load directly into Snowflake from an external stage while the check is on.

### Features

* **duckdb:** load json columns as VARIANT with json_type = "variant" ([c7ab321](https://github.com/sqlstack-io/sqlload/commit/c7ab3213f129fb092b071e29fbde61e371b98001))
* **files:** choose a files source's files by glob with pattern ([c7ab321](https://github.com/sqlstack-io/sqlload/commit/c7ab3213f129fb092b071e29fbde61e371b98001))
* **files:** CSV escape, quote = false, strict closing quotes and encoding checks ([c7ab321](https://github.com/sqlstack-io/sqlload/commit/c7ab3213f129fb092b071e29fbde61e371b98001))
* **files:** move or delete ZIP archives with after_load once every member read from them commits ([c7ab321](https://github.com/sqlstack-io/sqlload/commit/c7ab3213f129fb092b071e29fbde61e371b98001))
* **files:** order files by path with order = "path", skip existing empty folders with on_empty = "skip", number Google Sheets rows in _sqlload_source_row, and load an empty Sheets cell as NULL ([c7ab321](https://github.com/sqlstack-io/sqlload/commit/c7ab3213f129fb092b071e29fbde61e371b98001))
* **loader:** keep the newest row of a key across loads with newest_by, which replaces dedup_sort ([c7ab321](https://github.com/sqlstack-io/sqlload/commit/c7ab3213f129fb092b071e29fbde61e371b98001))
* **loader:** load every inferred column as text with infer_types = false ([c7ab321](https://github.com/sqlstack-io/sqlload/commit/c7ab3213f129fb092b071e29fbde61e371b98001))
* **loader:** mark the rows whose key the source no longer holds with deletes and load --sync-deletes, or that a tombstone table names with deletes_from ([c7ab321](https://github.com/sqlstack-io/sqlload/commit/c7ab3213f129fb092b071e29fbde61e371b98001))
* **plan:** state what a DuckDB table's peak memory scales with, in plan and the DuckDB docs ([c7ab321](https://github.com/sqlstack-io/sqlload/commit/c7ab3213f129fb092b071e29fbde61e371b98001))
* **python:** keep NaN and infinite floats from dict rows, or load them as NULL with on_nonfinite = "null" ([c7ab321](https://github.com/sqlstack-io/sqlload/commit/c7ab3213f129fb092b071e29fbde61e371b98001))
* **sources:** narrow a database table's reads with where, keeping its primary key and include patterns ([c7ab321](https://github.com/sqlstack-io/sqlload/commit/c7ab3213f129fb092b071e29fbde61e371b98001))


### Bug Fixes

* **files:** fail delete_insert on a below-range file held without a version or in a partition whose files left the folder ([c7ab321](https://github.com/sqlstack-io/sqlload/commit/c7ab3213f129fb092b071e29fbde61e371b98001))


### Performance Improvements

* **python:** run an sl.http job's page transform in one crossing instead of three threads per page ([c7ab321](https://github.com/sqlstack-io/sqlload/commit/c7ab3213f129fb092b071e29fbde61e371b98001))

## [0.53.0](https://github.com/sqlstack-io/sqlload/compare/v0.52.0...v0.53.0) (2026-11-16)


### ⚠ BREAKING CHANGES

* **names:** tables and columns load under snake_case names by default; set naming = "source" to keep the source's names, and rebuild existing tables with --reload. naming = "dlt" is removed: use compat = "dlt", which naming's default already matches. Repeated headers, which failed plan, are now numbered.
* **flatten:** under compat = "dlt", JSON and NDJSON files default to flatten = "all" and, on a warehouse, unnest = "all", so their lists load as child tables. A transform on such files gets objects as read and its output is flattened. A json pin, a mask, or an exclude_columns or allow_columns name on an object keeps it whole instead of failing plan, and a listed flatten path may now be dotted.
* **http:** sl.cells no longer takes key, names_from, name_key, id_key or header_row, and name is required: name=sl.listed("$.columns") names columns the response lists, sl.listed("$.columns", by_position=True) names them by position, and sl.header_row() takes the first row's cells.
* **parse:** sl.field(parse={"timestamp": format}) with a format without an offset loads timestamp_tz, the time read in the table's timezone or UTC, instead of timestamp_ntz. A %s format is refused; use epoch_s.
* **cursor:** rows a Python table's function returns outside the cursor window it was asked for fail the table by default; set on_cursor_out_of_range = "skip" to drop them. With timezone set, cursor_start and cursor flags without an offset are read in that zone rather than UTC, and ctx.cursor_value and ctx.cursor_end arrive in it.
* **odbc:** where an ODBC driver compares names case-sensitively, an include pattern whose own lookup finds a table no longer also finds a table whose name differs from it only in case (erp.Items beside erp.items); name each such table in include.
* **send:** MotherDuck, Snowflake and Databricks targets default to send = "at_commit", so their tables' rows reach the warehouse at each commit rather than batch by batch as they are read; set send = "per_batch" on the target, source or table to send each batch as it is read.

### Features

* **cursor:** check loaded rows against the cursor window asked for, and read times without a zone in the source's timezone ([144b4da](https://github.com/sqlstack-io/sqlload/commit/144b4da1395c0e340f97e4d83d4ce54abf19ad12))
* **flatten:** flatten nested objects on every source by dotted path or "all", list them in plan, and keep an object whole with a json pin ([144b4da](https://github.com/sqlstack-io/sqlload/commit/144b4da1395c0e340f97e4d83d4ce54abf19ad12))
* **http:** name cells from the data with sl.cells(name=...), name the repeated page a paginator returns, and fail on errors in 200 bodies with error_path ([144b4da](https://github.com/sqlstack-io/sqlload/commit/144b4da1395c0e340f97e4d83d4ce54abf19ad12))
* **names:** snake_case names by default, rename by map or [@sl](https://github.com/sl).rename function, number duplicate names, and compat = "dlt" for dlt's columns ([144b4da](https://github.com/sqlstack-io/sqlload/commit/144b4da1395c0e340f97e4d83d4ce54abf19ad12))
* **parse:** parse text columns on every source with a list of formats tried in turn, and tz for times without a zone ([144b4da](https://github.com/sqlstack-io/sqlload/commit/144b4da1395c0e340f97e4d83d4ce54abf19ad12))
* **plan:** show each connection and table discovery with its time as plan runs, with RUNNING rows for long steps and connected and discovered events ([144b4da](https://github.com/sqlstack-io/sqlload/commit/144b4da1395c0e340f97e4d83d4ce54abf19ad12))
* **send:** hold a commit's rows locally and send them in one burst, by default on targets billed while they run queries ([144b4da](https://github.com/sqlstack-io/sqlload/commit/144b4da1395c0e340f97e4d83d4ce54abf19ad12))


### Bug Fixes

* **names:** drop a Python table's excluded fields by the names they arrive under, so a camelCase or flattened field matching exclude_columns never loads ([144b4da](https://github.com/sqlstack-io/sqlload/commit/144b4da1395c0e340f97e4d83d4ce54abf19ad12))
* **odbc:** ask the driver only for the included tables, and read primary keys only when a table needs them ([144b4da](https://github.com/sqlstack-io/sqlload/commit/144b4da1395c0e340f97e4d83d4ce54abf19ad12))
* **website:** draw the SQLLoad mark at full size in the header and favicon ([#265](https://github.com/sqlstack-io/sqlload/issues/265)) ([0279211](https://github.com/sqlstack-io/sqlload/commit/02792112fb7c6535b8ea5188fc3cc1d0694c71db))


### Maintenance

* **website:** use the updated SQLStack mark in the footer credit ([#264](https://github.com/sqlstack-io/sqlload/issues/264)) ([81b8e26](https://github.com/sqlstack-io/sqlload/commit/81b8e26ac99836e4191170c7fa23041102af1cd7))

## [0.52.0](https://github.com/sqlstack-io/sqlload/compare/v0.51.0...v0.52.0) (2026-11-15)


### Features

* **cursor:** typed --start-cursor-ts/-int and --end-cursor-ts/-int flags as in SQLBuild, and an integer lookback on integer cursors ([e88a049](https://github.com/sqlstack-io/sqlload/commit/e88a049cc7d37e74cb5524bff3cb4e6f7d1feb79))
* **load:** load --follow prints the same plan line, table lines and live block as load ([e88a049](https://github.com/sqlstack-io/sqlload/commit/e88a049cc7d37e74cb5524bff3cb4e6f7d1feb79))
* **load:** report peak memory per run, and per table on Linux with --memory-per-table ([e88a049](https://github.com/sqlstack-io/sqlload/commit/e88a049cc7d37e74cb5524bff3cb4e6f7d1feb79))
* **odbc:** read long columns value by value under a per-table fetch buffer, and show it in plan ([e88a049](https://github.com/sqlstack-io/sqlload/commit/e88a049cc7d37e74cb5524bff3cb4e6f7d1feb79))
* **python:** plan checks sl.http field paths written as literals, so a bad path fails plan instead of load ([e88a049](https://github.com/sqlstack-io/sqlload/commit/e88a049cc7d37e74cb5524bff3cb4e6f7d1feb79))
* **python:** transform files, Sheets ranges and HTTP pages with a named [@sl](https://github.com/sl).transform function before they load, and --reload merge and move_to files tables ([e88a049](https://github.com/sqlstack-io/sqlload/commit/e88a049cc7d37e74cb5524bff3cb4e6f7d1feb79))


### Bug Fixes

* **cli:** write log lines without colour codes when stderr is not a terminal or NO_COLOR is set ([e88a049](https://github.com/sqlstack-io/sqlload/commit/e88a049cc7d37e74cb5524bff3cb4e6f7d1feb79))

## [0.51.0](https://github.com/sqlstack-io/sqlload/compare/v0.50.0...v0.51.0) (2026-11-15)


### ⚠ BREAKING CHANGES

* **merge:** merges match a NULL key part with a NULL. On a Postgres target, a merge table whose key column can be NULL (every Python and files table, and database columns without NOT NULL) fails plan until its unique index is recreated NULLS NOT DISTINCT, or null_keys = "fail" is set; Postgres 14 or older needs null_keys = "fail" or NOT NULL key columns. A key column an existing Postgres table declares NOT NULL needs neither. unique_key = "{primary_key}" with a nullable reported key column (including most BigQuery sources) fails plan; name the key columns. Repeated NULL keys in one commit collapse to one row, and on_duplicate_keys = "fail" fails on them; a files merge without _sqlload_source_row fails on a file repeating a key with NULLs in it. --reload of a merge with null_keys = "fail" fails on a NULL key. Tables that already hold copies from this bug keep them; see "NULLs in keys" under merge in the write strategies docs for the cleanup.
* **delete_insert:** delete_insert with replace_key and a cursor_column fails plan; drop cursor_column to read the whole source each run, or use merge. A files delete_insert by replace_key fails when a file holds a key value that another file still in the folder holds, in the same run or an earlier one; put each value's rows in one file, or remove the outdated file from the folder. Plan refuses such a table that excludes _sqlload_source_file. Under delete_insert on a partition cursor of a files source, a file that changed since it loaded, or a new file in a partition the table holds, below the range a load reads fails the table instead of being skipped (load it with --start-cursor or --reload, or switch to replace_key), and plan refuses such a table without _sqlload_source_file or _sqlload_source_version.
* **cursor:** an incremental load whose source has rows with a NULL cursor fails instead of skipping them, naming how many. Set null_cursor = "include" (merge) to read them on every run, list a column that is always set to coalesce with the cursor (cursor_column = ["updated_at", "created_at"]), or set null_cursor = "ignore" to keep skipping them. Under the default, each bounded read of a nullable cursor first counts NULL cursors: on BigQuery a query job, which needs bigquery.jobs.create and bills a scan of the cursor column; on Postgres a sequential scan when the column has no index.

### Features

* **cli:** plan and load print what matters for each table, and load streams events ([#253](https://github.com/sqlstack-io/sqlload/issues/253)) ([059a2cc](https://github.com/sqlstack-io/sqlload/commit/059a2ccdf3b28e5c5f893204d6fa39d159b15eaa))
* **delete_insert:** replace rows by replace_key, and fail instead of skipping a changed or new file below the cursor ([a451adf](https://github.com/sqlstack-io/sqlload/commit/a451adf451eab6340a8fc4ff904bed97dc689990))


### Bug Fixes

* **cursor:** fail a load whose source has rows with a NULL cursor, which never loaded after the first run; add null_cursor and coalesced cursor columns ([a451adf](https://github.com/sqlstack-io/sqlload/commit/a451adf451eab6340a8fc4ff904bed97dc689990))
* **merge:** match NULLs in a unique_key, so a row with a NULL key part no longer loads again on every run; null_keys = "fail" refuses NULL keys instead ([a451adf](https://github.com/sqlstack-io/sqlload/commit/a451adf451eab6340a8fc4ff904bed97dc689990))
* **odbc:** preload libstdc++ for MySQL Connector/ODBC on Linux, and name the fix for a driver registered under //odbc/ ([#251](https://github.com/sqlstack-io/sqlload/issues/251)) ([64743fb](https://github.com/sqlstack-io/sqlload/commit/64743fb89672373dc6f2f9a610ed02d38a757718))
* **reload:** take --start-cursor and --end-cursor, so a table with an integer batch_size can be reloaded ([a451adf](https://github.com/sqlstack-io/sqlload/commit/a451adf451eab6340a8fc4ff904bed97dc689990))
* **website:** keep docs tables inside the content column, check layout in CI, and give the Kafka exporter its own section ([#257](https://github.com/sqlstack-io/sqlload/issues/257)) ([afa6de9](https://github.com/sqlstack-io/sqlload/commit/afa6de95117f3e9e848550ddc184f4d7464a4bbf))


### Documentation

* **motherduck:** describe the separate process as users see it ([#258](https://github.com/sqlstack-io/sqlload/issues/258)) ([85ff26a](https://github.com/sqlstack-io/sqlload/commit/85ff26abc768b0a25766cc3d1fd387efa76fca8f))
* **orchestrators:** fix the per-table asset recipes when a table fails or the run can't start ([#256](https://github.com/sqlstack-io/sqlload/issues/256)) ([2570f8d](https://github.com/sqlstack-io/sqlload/commit/2570f8d334f234289ae76d88b100047419d1d850))
* **orchestrators:** give each table its own Prefect or Dagster asset, from the final --json report ([#255](https://github.com/sqlstack-io/sqlload/issues/255)) ([4f92aa8](https://github.com/sqlstack-io/sqlload/commit/4f92aa8978e959b68419695c7b44e6adaaaa5639))

## [0.50.0](https://github.com/sqlstack-io/sqlload/compare/v0.49.0...v0.50.0) (2026-11-14)


### ⚠ BREAKING CHANGES

* **http:** a field or key_path path using [*], .*, a filter, a slice, .. or a bracket in a key name now fails before any request instead of loading NULL (or reading a key literally named with brackets). Use [n] or [-1] for one item, or select the list's items as rows.

### Features

* **http:** read list items by index in field paths, and refuse path syntax that loaded NULL ([#249](https://github.com/sqlstack-io/sqlload/issues/249)) ([64f1025](https://github.com/sqlstack-io/sqlload/commit/64f1025a7825ca60f643e27d11f277d8c8772554))

## [0.49.0](https://github.com/sqlstack-io/sqlload/compare/v0.48.0...v0.49.0) (2026-11-14)


### Features

* **files:** Excel A1 ranges and column_names for headerless data; keep rotated OAuth refresh tokens ([#247](https://github.com/sqlstack-io/sqlload/issues/247)) ([d681cbc](https://github.com/sqlstack-io/sqlload/commit/d681cbc02362895aac852634ff65c5c2b85a0669))

## [0.48.0](https://github.com/sqlstack-io/sqlload/compare/v0.47.0...v0.48.0) (2026-11-14)


### Features

* HTTP read-ahead, field parsing and row context, and `sqll` as a short name ([#245](https://github.com/sqlstack-io/sqlload/issues/245)) ([d481e69](https://github.com/sqlstack-io/sqlload/commit/d481e69bd8bf1cdca19f1f51c0b999fbe6a9a4bd))

## [0.47.0](https://github.com/sqlstack-io/sqlload/compare/v0.46.0...v0.47.0) (2026-11-14)


### Features

* **odbc:** write cursor bounds as ODBC escapes, bind them at the column's digits, and check them at plan ([#243](https://github.com/sqlstack-io/sqlload/issues/243)) ([58f3674](https://github.com/sqlstack-io/sqlload/commit/58f3674708bdb6ab629d6ee8cba181ee58eded9c))

## [0.46.0](https://github.com/sqlstack-io/sqlload/compare/v0.45.0...v0.46.0) (2026-11-14)


### ⚠ BREAKING CHANGES

* **load:** a loader table without write_strategy, on the table or its source, fails plan; before, it took replace without a cursor_column and merge with one and a key. A merge table without unique_key fails plan; before, it merged on the primary key the source reported. Set write_strategy, and unique_key = "{primary_key}" or the key columns.

### Features

* **load:** require an explicit write_strategy and merge key on every loader table ([#241](https://github.com/sqlstack-io/sqlload/issues/241)) ([a476490](https://github.com/sqlstack-io/sqlload/commit/a476490d0485324bc20cca1155866129d631dc2d))

## [0.45.0](https://github.com/sqlstack-io/sqlload/compare/v0.44.0...v0.45.0) (2026-11-14)


### ⚠ BREAKING CHANGES

* **types,files,http:** a list column pinned array(int) or array(decimal(p,s)) over Parquet, Arrow or JSON-text lists fails on an element it would round or cut, instead of loading it changed; an append files table that excludes _sqlload_source_version fails plan; and an sl.http offset run whose first page is short but not empty makes one more request, failing when the API returns rows there.
* **load,kafka,http:** a Kafka stream whose committed offset can't be read stops instead of resuming from start_from; an append files table whose rows have an empty _sqlload_source_version fails until it is loaded with --reload; a pinned decimal or integer column on a Python, BigQuery or files source fails on a value with more decimal places than it keeps instead of rounding or truncating it; and an sl.http paginate or fan_out whose select path is missing from a response fails instead of reading no rows; set select_missing="empty" for APIs that leave out an empty list.

### Bug Fixes

* **load,kafka,http:** fail with clear errors instead of silent fallbacks ([#237](https://github.com/sqlstack-io/sqlload/issues/237)) ([c68a42e](https://github.com/sqlstack-io/sqlload/commit/c68a42e4485dc5b385ee466bf8f34891252ed1d1))
* **types,files,http:** refuse lossy list elements, require the source version, probe short offset pages ([#240](https://github.com/sqlstack-io/sqlload/issues/240)) ([4f3e22d](https://github.com/sqlstack-io/sqlload/commit/4f3e22d94a4ab1a4b7e79c5aae172bbee43da5dd))

## [0.44.0](https://github.com/sqlstack-io/sqlload/compare/v0.43.0...v0.44.0) (2026-11-14)


### ⚠ BREAKING CHANGES

* **load,odbc:** a table with a cursor_column and no key (no unique_key, and no primary key its source reports) no longer defaults to write_strategy = "delete_insert", whatever its source kind (postgres, odbc, snowflake, bigquery, files, python): plan refuses it. Set unique_key to merge on it, or set write_strategy = "delete_insert" (or "append") to keep loading it as before.

### Features

* **load,odbc:** refuse a cursor table without a key instead of defaulting to delete_insert ([#235](https://github.com/sqlstack-io/sqlload/issues/235)) ([97f149a](https://github.com/sqlstack-io/sqlload/commit/97f149a3bf5b548e01e71b338cbb5179d8d24a6c))

## [0.43.0](https://github.com/sqlstack-io/sqlload/compare/v0.42.1...v0.43.0) (2026-11-13)


### Features

* **http,load:** fan-out keys in POST bodies and batches of keys, load --fail-fast, and MySQL Connector/ODBC loader errors ([#233](https://github.com/sqlstack-io/sqlload/issues/233)) ([548f665](https://github.com/sqlstack-io/sqlload/commit/548f665110c4cd86347cb7cc17d1a74f2e9b3dbd))

## [0.42.1](https://github.com/sqlstack-io/sqlload/compare/v0.42.0...v0.42.1) (2026-11-13)


### Bug Fixes

* **files:** take flattened objects and child-table paths from the data, not from splitting names on __ ([#232](https://github.com/sqlstack-io/sqlload/issues/232)) ([01cf6de](https://github.com/sqlstack-io/sqlload/commit/01cf6de62fd0210667a007bfeeba9e967c061b98))
* **unnest:** keep list fields an earlier load chose wherever their child table names put them ([#230](https://github.com/sqlstack-io/sqlload/issues/230)) ([23b7a6c](https://github.com/sqlstack-io/sqlload/commit/23b7a6ccc785f87ee35f7a32caaa454043525678))

## [0.42.0](https://github.com/sqlstack-io/sqlload/compare/v0.41.1...v0.42.0) (2026-11-13)


### ⚠ BREAKING CHANGES

* **files:** under naming = "dlt", a JSON or NDJSON files source's object columns, which held JSON, stop receiving values, and its objects load into new parent__key columns instead. A child table whose list field holds __ is now named with each part (orders__a__b for a__B, not orders__a_b), so it loads into a new table.

### Features

* **files:** dlt naming safety: flatten objects, postgres_cdc under dlt names, drained after_load protection ([#229](https://github.com/sqlstack-io/sqlload/issues/229)) ([3ed131a](https://github.com/sqlstack-io/sqlload/commit/3ed131a3656b4cd852adb7e3242c4b4bde6078ea))
* **unnest:** child tables in more setups ([#227](https://github.com/sqlstack-io/sqlload/issues/227)) ([37dfdb4](https://github.com/sqlstack-io/sqlload/commit/37dfdb4e10cda701ae56bf0c2229da032fe41787))

## [0.41.1](https://github.com/sqlstack-io/sqlload/compare/v0.41.0...v0.41.1) (2026-11-13)


### Bug Fixes

* **unnest:** replace the child rows of merged roots whose ids their keys did not give ([#222](https://github.com/sqlstack-io/sqlload/issues/222)) ([af3f601](https://github.com/sqlstack-io/sqlload/commit/af3f601bd5951ebba8745e35dc9daa1c855c3af5))
* **unnest:** take only real child tables under unnest = "all" ([#223](https://github.com/sqlstack-io/sqlload/issues/223)) ([aaa6a9b](https://github.com/sqlstack-io/sqlload/commit/aaa6a9bb7985650bbb5d7a11dfb1411a01fee49a))

## [0.41.0](https://github.com/sqlstack-io/sqlload/compare/v0.40.0...v0.41.0) (2026-11-13)


### Features

* **unnest:** write child tables on ClickHouse targets ([#216](https://github.com/sqlstack-io/sqlload/issues/216)) ([292e611](https://github.com/sqlstack-io/sqlload/commit/292e6111d6fb710cb28115c4ae66521ab5b87e9d))


### Documentation

* 0.40.0 is released ([#221](https://github.com/sqlstack-io/sqlload/issues/221)) ([5ed4ae8](https://github.com/sqlstack-io/sqlload/commit/5ed4ae88be90dc733deb32e2d9120db5c71bdb18))
* add a guide for moving dlt pipelines to SQLLoad ([#220](https://github.com/sqlstack-io/sqlload/issues/220)) ([9fe8810](https://github.com/sqlstack-io/sqlload/commit/9fe88100a4c5f123ccf1e8f4380f9d2c81def27e))

## [0.40.0](https://github.com/sqlstack-io/sqlload/compare/v0.39.1...v0.40.0) (2026-11-13)


### Features

* **unnest:** child tables from list fields, row ids, and dlt's naming ([#215](https://github.com/sqlstack-io/sqlload/issues/215)) ([a928007](https://github.com/sqlstack-io/sqlload/commit/a9280072f1b2000897ecd8f0a120c109cc2ada5d))


### Documentation

* 0.39.1 is released ([#213](https://github.com/sqlstack-io/sqlload/issues/213)) ([6e798c0](https://github.com/sqlstack-io/sqlload/commit/6e798c068034abb004bb3b2f246acfb82f885f9d))

## [0.39.1](https://github.com/sqlstack-io/sqlload/compare/v0.39.0...v0.39.1) (2026-11-13)


### Bug Fixes

* **files:** a folder after_load emptied skips its table instead of failing the load ([#210](https://github.com/sqlstack-io/sqlload/issues/210)) ([5b74442](https://github.com/sqlstack-io/sqlload/commit/5b7444209e37e28bc737c2d296cb5a08f41fe08c))


### Documentation

* drop the not-released marks for 0.39.0 ([#209](https://github.com/sqlstack-io/sqlload/issues/209)) ([2596ea9](https://github.com/sqlstack-io/sqlload/commit/2596ea9049f5b283ecadee2fcc68bc95c2bf49f5))

## [0.39.0](https://github.com/sqlstack-io/sqlload/compare/v0.38.0...v0.39.0) (2026-11-12)


### Features

* **files:** after_load deletes or moves files once their rows commit ([#204](https://github.com/sqlstack-io/sqlload/issues/204)) ([c50a611](https://github.com/sqlstack-io/sqlload/commit/c50a611d431f8ad2786ea6d9d94964ff4ded0488))
* **merge:** keep one row per repeated key in a merge commit (on_duplicate_keys, dedup_sort) ([#207](https://github.com/sqlstack-io/sqlload/issues/207)) ([8fbeec1](https://github.com/sqlstack-io/sqlload/commit/8fbeec10ce36f36daf6f92be85b4ace2587d7128))
* **odbc:** ODBC in the release wheels, typed cursor bounds, live driver tests on Linux and Windows ([#198](https://github.com/sqlstack-io/sqlload/issues/198)) ([332fa27](https://github.com/sqlstack-io/sqlload/commit/332fa274518b9d0ee8cdc2b13ba7ee1172462854))


### Documentation

* drop the not-released marks for 0.37.0 and 0.38.0; ODBC wheels ship in 0.39.0 ([#205](https://github.com/sqlstack-io/sqlload/issues/205)) ([d55ff1e](https://github.com/sqlstack-io/sqlload/commit/d55ff1e6a6dda6a4dca9735a0ad794985031d184))

## [0.38.0](https://github.com/sqlstack-io/sqlload/compare/v0.37.0...v0.38.0) (2026-11-12)


### Features

* **files:** merge files sources file by file, oldest modified first ([#201](https://github.com/sqlstack-io/sqlload/issues/201)) ([bcc7cca](https://github.com/sqlstack-io/sqlload/commit/bcc7cca80a60fa21c7dcdc9556f44e7432a04d70))

## [0.37.0](https://github.com/sqlstack-io/sqlload/compare/v0.36.0...v0.37.0) (2026-11-12)


### Features

* **http:** cells= pivots rows of cells into typed columns ([#200](https://github.com/sqlstack-io/sqlload/issues/200)) ([2c1b298](https://github.com/sqlstack-io/sqlload/commit/2c1b298947cfe2f4f2ec785723d76248330b37be))
* **http:** multi-level fan-out for sl.http ([#196](https://github.com/sqlstack-io/sqlload/issues/196)) ([6376092](https://github.com/sqlstack-io/sqlload/commit/6376092503112025ebca95ee0f4225882a2e7fc2))
* **loader:** constant columns on any table, for several tenants in one table ([#199](https://github.com/sqlstack-io/sqlload/issues/199)) ([c3f997c](https://github.com/sqlstack-io/sqlload/commit/c3f997c30f88e7621ea760cdd33f838e0782b9ea))
* Windows and macOS Intel wheels and CLI, with Windows CI ([#181](https://github.com/sqlstack-io/sqlload/issues/181)) ([090077f](https://github.com/sqlstack-io/sqlload/commit/090077f4c555d7370ed6151b05ad258e4a813dfe))


### Documentation

* drop the not-released marks for 0.36.0 ([#197](https://github.com/sqlstack-io/sqlload/issues/197)) ([3039010](https://github.com/sqlstack-io/sqlload/commit/30390101e915f27d6378f2452b71c9bc3a873d82))
* **files:** mark 0.35.0 features released; ci(verify): stop cancelling main runs ([#194](https://github.com/sqlstack-io/sqlload/issues/194)) ([1e41a16](https://github.com/sqlstack-io/sqlload/commit/1e41a1614ab575d6c82e0749f66f02c186490d62))

## [0.36.0](https://github.com/sqlstack-io/sqlload/compare/v0.35.0...v0.36.0) (2026-11-12)


### Features

* **http:** OAuth2 password grant for sl.http ([#193](https://github.com/sqlstack-io/sqlload/issues/193)) ([f9960a7](https://github.com/sqlstack-io/sqlload/commit/f9960a7b0aebea5271e7f54c8189887ffa5c90a1))
* **http:** POST with a JSON body, and paging and cursors in the body ([#191](https://github.com/sqlstack-io/sqlload/issues/191)) ([e6ca559](https://github.com/sqlstack-io/sqlload/commit/e6ca559d89048c31323ab2127fde046b573ccfb1))
* **sheets:** read as a Google user through installed-app OAuth ([#190](https://github.com/sqlstack-io/sqlload/issues/190)) ([8f48b05](https://github.com/sqlstack-io/sqlload/commit/8f48b05490239efd8346447c47af0dd67e84d9dc))

## [0.35.0](https://github.com/sqlstack-io/sqlload/compare/v0.34.0...v0.35.0) (2026-11-12)


### Features

* **files:** read CSV in other encodings and skip leading lines ([#185](https://github.com/sqlstack-io/sqlload/issues/185)) ([4fdcd08](https://github.com/sqlstack-io/sqlload/commit/4fdcd08f989b7d1ddebdae08e8f012f4120f1e05))
* **files:** read Excel, XML and ZIP inputs ([#187](https://github.com/sqlstack-io/sqlload/issues/187)) ([2b496b6](https://github.com/sqlstack-io/sqlload/commit/2b496b69b97b38a55ad9b7465cefec95c076e208))


### Documentation

* **cli:** mark exit 75 and retryable as released in 0.34.0 ([#188](https://github.com/sqlstack-io/sqlload/issues/188)) ([121c005](https://github.com/sqlstack-io/sqlload/commit/121c00566b2c8494b7ea863967e665a64e1466ff))
* **motherduck:** drop the not-released-yet marks now that 0.34.0 is published ([#189](https://github.com/sqlstack-io/sqlload/issues/189)) ([9fce673](https://github.com/sqlstack-io/sqlload/commit/9fce673826f1be9df79473048824b0042a4f4d0a))

## [0.34.0](https://github.com/sqlstack-io/sqlload/compare/v0.33.6...v0.34.0) (2026-11-12)


### Features

* **load:** exit 75 and report retryable when a rerun may fix every failure ([#183](https://github.com/sqlstack-io/sqlload/issues/183)) ([74d1abe](https://github.com/sqlstack-io/sqlload/commit/74d1abeef9ea786bcf8a8ee83953b34ba518d6f0))
* **motherduck:** connect through a separate DuckDB 1.5 process (install sqlload[motherduck]), as MotherDuck doesn't accept DuckDB 2.0 clients yet ([#182](https://github.com/sqlstack-io/sqlload/issues/182)) ([2a11162](https://github.com/sqlstack-io/sqlload/commit/2a1116263935728bf6545d116444e69208e6fc82))

## [0.33.6](https://github.com/sqlstack-io/sqlload/compare/v0.33.5...v0.33.6) (2026-11-10)


### Documentation

* list each system once with its source and target support ([#179](https://github.com/sqlstack-io/sqlload/issues/179)) ([a3e319f](https://github.com/sqlstack-io/sqlload/commit/a3e319f7e07fb9ba9b4a689d1a71552faf587921))

## [0.33.5](https://github.com/sqlstack-io/sqlload/compare/v0.33.4...v0.33.5) (2026-11-09)


### Performance Improvements

* **clickhouse:** publish a delete_insert read in windows once per run; a stopped run publishes nothing, so split long backfills with --end-cursor ([#176](https://github.com/sqlstack-io/sqlload/issues/176)) ([164df2b](https://github.com/sqlstack-io/sqlload/commit/164df2b44ae6b04d245b6418a3a42476cbfa0036))

## [0.33.4](https://github.com/sqlstack-io/sqlload/compare/v0.33.3...v0.33.4) (2026-11-09)


### Performance Improvements

* **clickhouse:** send inserts zstd-compressed, and write each insert's rows before it returns ([#175](https://github.com/sqlstack-io/sqlload/issues/175)) ([a7476f0](https://github.com/sqlstack-io/sqlload/commit/a7476f0902a4a960631ebdd8d08ffdb9d651662f))

## [0.33.3](https://github.com/sqlstack-io/sqlload/compare/v0.33.2...v0.33.3) (2026-11-09)


### Performance Improvements

* **clickhouse:** insert the delta ordered by the partition key, so a load makes one part per partition ([#174](https://github.com/sqlstack-io/sqlload/issues/174)) ([7b2529e](https://github.com/sqlstack-io/sqlload/commit/7b2529e1e250be83f90046184ceea8fb52167db2))


### Documentation

* reorganise the docs into Getting Started, Guides, Concepts, Connectors and Reference ([#172](https://github.com/sqlstack-io/sqlload/issues/172)) ([22ea3bc](https://github.com/sqlstack-io/sqlload/commit/22ea3bc6a45f0ccc512492cf81e057da41fb67f6))

## [0.33.2](https://github.com/sqlstack-io/sqlload/compare/v0.33.1...v0.33.2) (2026-11-09)


### Bug Fixes

* drop the pre-release status from the package metadata ([#171](https://github.com/sqlstack-io/sqlload/issues/171)) ([28a274d](https://github.com/sqlstack-io/sqlload/commit/28a274db8005689bd3f712e45414a1a55f4c0f71))


### Documentation

* a short README in the SQLStack style, and the same page on PyPI ([#168](https://github.com/sqlstack-io/sqlload/issues/168)) ([cbb1344](https://github.com/sqlstack-io/sqlload/commit/cbb1344d5d82d942dd332409113f8cb22455ff88))
* **clickhouse:** drop the ReplacingMergeTree(_sqlload_loaded_at) example, which ClickHouse refuses ([#170](https://github.com/sqlstack-io/sqlload/issues/170)) ([e452d56](https://github.com/sqlstack-io/sqlload/commit/e452d56bed751154cdd3ce9a0ae5ff8455c18198))

## [0.33.1](https://github.com/sqlstack-io/sqlload/compare/v0.33.0...v0.33.1) (2026-11-09)


### Bug Fixes

* **clickhouse:** drop a partition the window empties instead of replacing it (ClickHouse 26.6 and later refuse the replace) ([#163](https://github.com/sqlstack-io/sqlload/issues/163)) ([36b45b4](https://github.com/sqlstack-io/sqlload/commit/36b45b45e4ee5c3d25cc092863f5c8f99a76cabc))
* **clickhouse:** keep rebuilding partitions from their kept rows on servers before 25.5 ([#166](https://github.com/sqlstack-io/sqlload/issues/166)) ([4ea0770](https://github.com/sqlstack-io/sqlload/commit/4ea0770425d570f437c45197027d5c93baf80e9a))
* **clickhouse:** read a NULL as NULL, so plan works on an empty table with a cursor ([#167](https://github.com/sqlstack-io/sqlload/issues/167)) ([238364e](https://github.com/sqlstack-io/sqlload/commit/238364e92dad73cc06c6ff20de64d811ea6f7929))


### Performance Improvements

* **clickhouse:** hard-link touched partitions and delete the replaced rows instead of copying kept rows (ClickHouse 25.5 and later) ([8437246](https://github.com/sqlstack-io/sqlload/commit/84372464ff8ae2232ac5a3c88a2367fe55a59155))

## [0.33.0](https://github.com/sqlstack-io/sqlload/compare/v0.32.0...v0.33.0) (2026-11-09)


### Features

* **motherduck:** a MotherDuck target (beta; MotherDuck doesn't accept DuckDB 2.0 clients yet, so it can't connect until it does) ([eb4587b](https://github.com/sqlstack-io/sqlload/commit/eb4587b5137b7d5c147d75b4df07b760a1519d93))


### Documentation

* 0.31.0 and 0.32.0 on sqlload.io: marks updated as released ([#160](https://github.com/sqlstack-io/sqlload/issues/160)) ([f109c3f](https://github.com/sqlstack-io/sqlload/commit/f109c3fe98215e73b3096f40c1dd65d0ead9fefb))

## [0.32.0](https://github.com/sqlstack-io/sqlload/compare/v0.31.0...v0.32.0) (2026-11-09)


### Features

* **files:** read files sources from an SFTP server ([ec28bb8](https://github.com/sqlstack-io/sqlload/commit/ec28bb8ec15c44d9552f6fdbbf79b342eca423c5))
* **ssh:** sign in to SSH servers with a password ([3a2ce6e](https://github.com/sqlstack-io/sqlload/commit/3a2ce6e25afef9a625cf5e182607ad84fb35de20))

## [0.31.0](https://github.com/sqlstack-io/sqlload/compare/v0.30.0...v0.31.0) (2026-11-09)


### Features

* **plan:** note what an added or widened column's type loses ([ab20236](https://github.com/sqlstack-io/sqlload/commit/ab20236bfcd1a2bb34b200cb646aee5a7663038d))


### Bug Fixes

* **plan:** word every array's loss note one way, and base Snowflake's on its element type ([d8c6acd](https://github.com/sqlstack-io/sqlload/commit/d8c6acd6796e568cf09d2cef1460e6150c861dc5))


### Documentation

* 0.29.0 and 0.30.0 on sqlload.io: marks updated as released ([#157](https://github.com/sqlstack-io/sqlload/issues/157)) ([28af43c](https://github.com/sqlstack-io/sqlload/commit/28af43ca267f4727b31e432ec82ecd0f784ce4f9))

## [0.30.0](https://github.com/sqlstack-io/sqlload/compare/v0.29.0...v0.30.0) (2026-11-09)


### Features

* **bigquery:** a BigQuery source through the Storage Read API ([9e71946](https://github.com/sqlstack-io/sqlload/commit/9e71946e95039b1742ad220f04b0604afb0e9770))


### Bug Fixes

* **loader:** numeric cursor bounds compare as bare numbers ([fc91743](https://github.com/sqlstack-io/sqlload/commit/fc91743f63d103695670e47ef38c03a9261b72eb))
* **odbc:** bind text cursor bounds as parameters (affects 0.27.0–0.29.0: on a database that reads backslash escapes, a text cursor maximum holding a backslash made later incremental loads of that table fail, and other escapes could skip rows or read them again) ([#153](https://github.com/sqlstack-io/sqlload/issues/153)) ([82678f2](https://github.com/sqlstack-io/sqlload/commit/82678f20ae743535cc6eb627171f1c01b9465646))
* **snowflake:** escape backslashes in source cursor bounds (affects 0.26.0–0.29.0: a text cursor maximum holding a backslash made later incremental loads of that table fail, and other escapes could skip rows or read them again) ([9c97c62](https://github.com/sqlstack-io/sqlload/commit/9c97c62e847ec36374c9c05248459c1dc09d1ad3))

## [0.29.0](https://github.com/sqlstack-io/sqlload/compare/v0.28.0...v0.29.0) (2026-11-09)


### Features

* **plan:** note that an integer array pin cuts float list elements ([0721349](https://github.com/sqlstack-io/sqlload/commit/07213496f667534539f29b57be02eeb200791e2b))
* **plan:** note what each column's destination type loses ([c669c3e](https://github.com/sqlstack-io/sqlload/commit/c669c3e10995870559c2aaba23cf47b25e31c3ca))


### Bug Fixes

* **files:** refuse a native type for partition, path and constant columns at plan ([b62459c](https://github.com/sqlstack-io/sqlload/commit/b62459c428742c83ae02ec47112684bd472f5f62))
* **plan:** keep the files loss note for native path columns, and let mask win ([#147](https://github.com/sqlstack-io/sqlload/issues/147)) ([1b03c8a](https://github.com/sqlstack-io/sqlload/commit/1b03c8a9ad5aaac4d88270c2131ada298e2c042e))
* **plan:** refuse a native type pinned for a files target at plan ([#146](https://github.com/sqlstack-io/sqlload/issues/146)) ([b0f90e5](https://github.com/sqlstack-io/sqlload/commit/b0f90e510f599601ce526c480f6524377cfdac35))
* **python:** keep NaN and infinities in Arrow float lists pinned as arrays ([dc85521](https://github.com/sqlstack-io/sqlload/commit/dc8552148180f39382f68f3cacf41b6a8815cd27))
* **python:** pinned Arrow list columns keep their values across batches ([674c068](https://github.com/sqlstack-io/sqlload/commit/674c0689e58e8f7f1c942f8203d154d2380eaeb0))
* **snowflake:** refuse an array pin over an existing VARIANT json column ([155384e](https://github.com/sqlstack-io/sqlload/commit/155384e3f7e10176f856e792ab7c90397c2dbb56))


### Documentation

* 0.28.0 on sqlload.io: browser sign-in marked as released ([c9117c6](https://github.com/sqlstack-io/sqlload/commit/c9117c62cfb3ef35f2a775febe9bb453b3e4da5f))
* CSV files targets in the target lists, and BigQuery arrays as shipped in 0.27.0 ([23efee0](https://github.com/sqlstack-io/sqlload/commit/23efee0f2495abc9b91665da1e2af6c736d6f71e))

## [0.28.0](https://github.com/sqlstack-io/sqlload/compare/v0.27.0...v0.28.0) (2026-11-09)


### Features

* **snowflake:** sign in in the browser with OAuth (CHI-1079 slice 1) ([#137](https://github.com/sqlstack-io/sqlload/issues/137)) ([026e2e2](https://github.com/sqlstack-io/sqlload/commit/026e2e21793fdeed89bc52ea378405f023ad86de))


### Documentation

* 0.27.0 on sqlload.io: release marks and the full source list ([#142](https://github.com/sqlstack-io/sqlload/issues/142)) ([f06191b](https://github.com/sqlstack-io/sqlload/commit/f06191bc26debe11b3c95953f7cb5fb8b691419b))

## [0.27.0](https://github.com/sqlstack-io/sqlload/compare/v0.26.0...v0.27.0) (2026-11-08)


### ⚠ BREAKING CHANGES

* **loader:** text cursors compare by code point on Postgres and Snowflake sources and targets. Keys that only increase in a linguistic order (apple1, Banana2, cherry3, Date4) can fall below the maximum and stop being read; keys that increase in either order are unaffected. On Postgres a plain index on a text cursor no longer serves the read, the maximum or the deletes: create it as (col COLLATE "C").

### Features

* **cli:** apply --json and load --json print the run's result ([#135](https://github.com/sqlstack-io/sqlload/issues/135)) ([dd64b11](https://github.com/sqlstack-io/sqlload/commit/dd64b11a418a1447789d8bbcc8ec1406caed1011))
* **files:** CSV output for files targets ([#113](https://github.com/sqlstack-io/sqlload/issues/113)) ([c2083b5](https://github.com/sqlstack-io/sqlload/commit/c2083b5ef805b4af5adc89198cc7ff216722ebae))
* **files:** files source into a files target ([#127](https://github.com/sqlstack-io/sqlload/issues/127)) ([3cbaf73](https://github.com/sqlstack-io/sqlload/commit/3cbaf73ef29bdb16c4e21bcc947d2afdf53401b8))
* **files:** lease a files target table so only one load writes it ([#124](https://github.com/sqlstack-io/sqlload/issues/124)) ([e28336d](https://github.com/sqlstack-io/sqlload/commit/e28336d41df601b3beb4236bad3810d708e5452d))
* **files:** load each JSON object or CSV line whole (shape = "record") ([#121](https://github.com/sqlstack-io/sqlload/issues/121)) ([683523a](https://github.com/sqlstack-io/sqlload/commit/683523ab5c7d55f377c3cb769655ca9ecc0bc225))
* **files:** load Parquet list, struct and map columns as json ([#123](https://github.com/sqlstack-io/sqlload/issues/123)) ([ca499c7](https://github.com/sqlstack-io/sqlload/commit/ca499c7c8a8f6534cfc5e9c5f4a698b93e24fc18))
* **http:** OAuth2 client credentials and refresh-token auth for sl.http ([#129](https://github.com/sqlstack-io/sqlload/issues/129)) ([73a4ebb](https://github.com/sqlstack-io/sqlload/commit/73a4ebb40a9185f1e428fd351635304dd3635a9b))
* **http:** project JSON rows with fields and keep_record ([#131](https://github.com/sqlstack-io/sqlload/issues/131)) ([1a80c47](https://github.com/sqlstack-io/sqlload/commit/1a80c470a6de2ae72d2897dd761efe0f8fd8f54a))
* **postgres:** SSH tunnels for Postgres connections ([#111](https://github.com/sqlstack-io/sqlload/issues/111)) ([61e3b35](https://github.com/sqlstack-io/sqlload/commit/61e3b35416e389e07fc641c80e0b53cc125957eb))
* **s3:** read the AWS shared credentials file and a profile per s3 connection ([#136](https://github.com/sqlstack-io/sqlload/issues/136)) ([c9adc1e](https://github.com/sqlstack-io/sqlload/commit/c9adc1ee86e15ac330ee6e0f4c3c5c0715d2d5c0))
* **snowflake:** let DuckDB load files unloaded to an S3 stage itself ([#125](https://github.com/sqlstack-io/sqlload/issues/125)) ([f8658ba](https://github.com/sqlstack-io/sqlload/commit/f8658ba94fb1e3a4a9eac34d63a466d8b203fe09))
* **sources:** Google Sheets source ([#117](https://github.com/sqlstack-io/sqlload/issues/117)) ([28b51ba](https://github.com/sqlstack-io/sqlload/commit/28b51baa45bef8a97cbd68a06ee50a98b7c64e1e))
* **sources:** ODBC source ([#122](https://github.com/sqlstack-io/sqlload/issues/122)) ([9077d6e](https://github.com/sqlstack-io/sqlload/commit/9077d6ed0eb2eca272f7cbb0cda2b0026a705a7a))
* **types:** array(&lt;scalar&gt;) column type across destinations and sources ([#128](https://github.com/sqlstack-io/sqlload/issues/128)) ([f312cf9](https://github.com/sqlstack-io/sqlload/commit/f312cf9bde0c232b617f05804f6d387593bd78da))


### Bug Fixes

* **build:** bring Cargo.lock in line with the manifests so --locked works ([#139](https://github.com/sqlstack-io/sqlload/issues/139)) ([8b4ff84](https://github.com/sqlstack-io/sqlload/commit/8b4ff849621ae0f36c08ea6c01669f9b57c9cd3b))
* **loader:** compare text cursors by code point on source and destination ([#126](https://github.com/sqlstack-io/sqlload/issues/126)) ([1f6b66c](https://github.com/sqlstack-io/sqlload/commit/1f6b66c962005df917548b117c6334fd9712a9d4))
* **loader:** plan says an append reads after the cursor's maximum ([#116](https://github.com/sqlstack-io/sqlload/issues/116)) ([f1b20fc](https://github.com/sqlstack-io/sqlload/commit/f1b20fc4aef42fc5e10fefe967e4b4034c5be557))


### Performance Improvements

* **files:** delete files in bulk instead of one request each ([#133](https://github.com/sqlstack-io/sqlload/issues/133)) ([532214b](https://github.com/sqlstack-io/sqlload/commit/532214b9b596c139d3079397a72238b18f036204))
* **files:** stream DuckDB's direct load and read Parquet footers in one request ([#138](https://github.com/sqlstack-io/sqlload/issues/138)) ([821c517](https://github.com/sqlstack-io/sqlload/commit/821c517ecd17f8b43a919c084c270b80fc07bcc2))
* **snowflake:** have DuckDB read internal-stage unloads downloaded to a local folder ([#140](https://github.com/sqlstack-io/sqlload/issues/140)) ([ded51ac](https://github.com/sqlstack-io/sqlload/commit/ded51ac4dd37f13842884ef80302efc7f53f92a3))
* **snowflake:** list source tables with SHOW and DESCRIBE instead of the catalog views ([#134](https://github.com/sqlstack-io/sqlload/issues/134)) ([ff6fdd1](https://github.com/sqlstack-io/sqlload/commit/ff6fdd1385a98ebcc026f770a99720d2ea97c178))


### Documentation

* 0.26.0 on sqlload.io: ClickHouse and Postgres targets, checks before publish ([#132](https://github.com/sqlstack-io/sqlload/issues/132)) ([11c8d82](https://github.com/sqlstack-io/sqlload/commit/11c8d82254f4e11e793dba9cb8be93209fb163c9))

## [0.26.0](https://github.com/sqlstack-io/sqlload/compare/v0.25.0...v0.26.0) (2026-11-08)


### Features

* **clickhouse:** load into ClickHouse with exchange swaps and partition publishes ([#107](https://github.com/sqlstack-io/sqlload/issues/107)) ([dd69626](https://github.com/sqlstack-io/sqlload/commit/dd6962688b40e48aa8c4767a19bc5fba60d4f134))
* **clickhouse:** read Parquet files from S3 with s3() ([#115](https://github.com/sqlstack-io/sqlload/issues/115)) ([6f2693c](https://github.com/sqlstack-io/sqlload/commit/6f2693ce5322b0232018cf1df54cdba35aee086a))
* **files:** columns from path templates and constant columns ([#108](https://github.com/sqlstack-io/sqlload/issues/108)) ([2b07f4a](https://github.com/sqlstack-io/sqlload/commit/2b07f4aea948f1ec9a1aa4dcd22cb7d01aa57dde))
* **loader:** checks before publish (unique, not_null, min_rows, max_row_drop) ([#119](https://github.com/sqlstack-io/sqlload/issues/119)) ([11b705b](https://github.com/sqlstack-io/sqlload/commit/11b705b185df9c2c67f4940f0f1915b1f4682f4f))
* **postgres:** load into Postgres targets ([#109](https://github.com/sqlstack-io/sqlload/issues/109)) ([6f430f7](https://github.com/sqlstack-io/sqlload/commit/6f430f789becea24fb100905c5e0b017ebbfeb8a))
* **snowflake:** Snowflake as a source, read by unload ([#110](https://github.com/sqlstack-io/sqlload/issues/110)) ([b704369](https://github.com/sqlstack-io/sqlload/commit/b704369b1bd0b01c3c6dbb75be3e9876bb0696a1))


### Documentation

* document Postgres TLS and the append cursor default in 0.25.0 ([#114](https://github.com/sqlstack-io/sqlload/issues/114)) ([977e8d4](https://github.com/sqlstack-io/sqlload/commit/977e8d422a0e63429aad03d106cca84c1f82ec95))
* **snowflake:** mark the Snowflake source as from 0.26.0, not released yet ([#120](https://github.com/sqlstack-io/sqlload/issues/120)) ([80d913c](https://github.com/sqlstack-io/sqlload/commit/80d913c9971581cc5c40aa355cbaf07b6ea64a17))

## [0.25.0](https://github.com/sqlstack-io/sqlload/compare/v0.24.0...v0.25.0) (2026-11-08)


### ⚠ BREAKING CHANGES

* **loader:** `append` with a cursor reads after the destination's maximum (`>`) instead of from it (`>=`), so re-runs no longer append the rows at the maximum again. Set `append_cursor_inclusive = true` to keep the old read. `append` with a `date` cursor is now refused; use `delete_insert` or `merge`. Python table functions see `ctx.cursor_inclusive = False` on re-runs.

### Features

* **postgres:** TLS for Postgres sources and replication ([#105](https://github.com/sqlstack-io/sqlload/issues/105)) ([d4d7b16](https://github.com/sqlstack-io/sqlload/commit/d4d7b16100c3ee8322b22b5b15f17231141f3ce3))


### Bug Fixes

* **loader:** append reads after the cursor's maximum by default ([#106](https://github.com/sqlstack-io/sqlload/issues/106)) ([00e8632](https://github.com/sqlstack-io/sqlload/commit/00e8632f49a148c96f25618d4547bfc30774c446))
* **python:** name a files-target table by its folder when refusing to empty it ([#102](https://github.com/sqlstack-io/sqlload/issues/102)) ([ce22a00](https://github.com/sqlstack-io/sqlload/commit/ce22a007b726824333f15ace5ddce02c49cd725e))


### Documentation

* document the BigQuery target and 0.24.0 ([#103](https://github.com/sqlstack-io/sqlload/issues/103)) ([91e911a](https://github.com/sqlstack-io/sqlload/commit/91e911aedd5a09ce1905f55cf23ae3dffe9abb4b))

## [0.24.0](https://github.com/sqlstack-io/sqlload/compare/v0.23.0...v0.24.0) (2026-11-08)


### Features

* **bigquery:** load rows through the Storage Write API ([#100](https://github.com/sqlstack-io/sqlload/issues/100)) ([d4565d9](https://github.com/sqlstack-io/sqlload/commit/d4565d9e7939ba6d9d92b7b0b53741872d9b857d))
* **bigquery:** plan, apply and diff BigQuery targets, with the Storage Write API transport ([#98](https://github.com/sqlstack-io/sqlload/issues/98)) ([314c555](https://github.com/sqlstack-io/sqlload/commit/314c55521d487440c08da5d1faa7338566630e25))


### Bug Fixes

* **cdc:** name files-target tables by their folder in the load tally ([#101](https://github.com/sqlstack-io/sqlload/issues/101)) ([c9cc953](https://github.com/sqlstack-io/sqlload/commit/c9cc9539122e039c03ae39e88a55662f0750438e))


### Documentation

* document Postgres CDC into Databricks in 0.23.0 ([#97](https://github.com/sqlstack-io/sqlload/issues/97)) ([9fcd64f](https://github.com/sqlstack-io/sqlload/commit/9fcd64ff1d2f141e4aa806fc42218b1c4d02d843))

## [0.23.0](https://github.com/sqlstack-io/sqlload/compare/v0.22.0...v0.23.0) (2026-11-07)


### Features

* **cdc:** apply Postgres changes to Databricks targets ([#96](https://github.com/sqlstack-io/sqlload/issues/96)) ([1b46ef7](https://github.com/sqlstack-io/sqlload/commit/1b46ef77492796f4e0fc5a0356ab855790352e62))


### Documentation

* document --reload refusing Postgres CDC tables in 0.22.0 ([#94](https://github.com/sqlstack-io/sqlload/issues/94)) ([4eaf794](https://github.com/sqlstack-io/sqlload/commit/4eaf7941eabc4c5038c65b9e1bf5b84a1dc122de))

## [0.22.0](https://github.com/sqlstack-io/sqlload/compare/v0.21.0...v0.22.0) (2026-11-07)


### ⚠ BREAKING CHANGES

* **cdc:** a bare `load --reload` on a project with a postgres_cdc source now refuses that source's tables and exits 1, while the project's other tables still rebuild. Use `--resnapshot` to copy captured tables again, or `--exclude` the CDC source to reload the rest.

### Bug Fixes

* **cdc:** refuse --reload for captured tables on every target ([#91](https://github.com/sqlstack-io/sqlload/issues/91)) ([e57f6d0](https://github.com/sqlstack-io/sqlload/commit/e57f6d0bfb29835ef94e8831d2e6cc71b6490844))
* **loader:** scope a source's problems to commands that select it ([#90](https://github.com/sqlstack-io/sqlload/issues/90)) ([afef55d](https://github.com/sqlstack-io/sqlload/commit/afef55d5d5f1558566c114828c0fc803bf2ac235))


### Documentation

* document Postgres CDC into files targets in 0.21.0 ([#93](https://github.com/sqlstack-io/sqlload/issues/93)) ([f298876](https://github.com/sqlstack-io/sqlload/commit/f298876a8faf79fb86e52ca9e08a4fc2d19444bb))

## [0.21.0](https://github.com/sqlstack-io/sqlload/compare/v0.20.0...v0.21.0) (2026-11-07)


### Features

* **cdc:** load a Postgres CDC changelog into files targets ([#88](https://github.com/sqlstack-io/sqlload/issues/88)) ([f283bcb](https://github.com/sqlstack-io/sqlload/commit/f283bcbaccc0e08de7fde684aec93737856b40c8))


### Bug Fixes

* **cdc:** say re-planning, not run it again, when --follow plans again ([#89](https://github.com/sqlstack-io/sqlload/issues/89)) ([adff9f4](https://github.com/sqlstack-io/sqlload/commit/adff9f458edabf7ef6f29c4b5efb205833222989))


### Documentation

* document load --follow for Postgres CDC in 0.20.0 ([#86](https://github.com/sqlstack-io/sqlload/issues/86)) ([e1b5b25](https://github.com/sqlstack-io/sqlload/commit/e1b5b253ef27a0d7f7a8e703ffc0a176550bda19))

## [0.20.0](https://github.com/sqlstack-io/sqlload/compare/v0.19.0...v0.20.0) (2026-11-07)


### Features

* **cdc:** keep streaming with load --follow ([#84](https://github.com/sqlstack-io/sqlload/issues/84)) ([0a58247](https://github.com/sqlstack-io/sqlload/commit/0a5824773ad9b979fa6ecc61c18eb57f1d21c739))


### Documentation

* **readme:** give the README a landing page like the other SQLStack tools ([#83](https://github.com/sqlstack-io/sqlload/issues/83)) ([08e2ec6](https://github.com/sqlstack-io/sqlload/commit/08e2ec6df4a4f9dcef503297b5715ae508113a5a))
* **site:** add a social preview image ([#80](https://github.com/sqlstack-io/sqlload/issues/80)) ([4d127ad](https://github.com/sqlstack-io/sqlload/commit/4d127ad4a9a89ac612b4f2ea2e4e1b77d19afc60))
* **site:** document Postgres CDC tables joining a source in 0.19.0 ([#85](https://github.com/sqlstack-io/sqlload/issues/85)) ([d0f6706](https://github.com/sqlstack-io/sqlload/commit/d0f67061f222cfd74beeeb1298746931580337a2))
* **site:** set the wordmark in Space Grotesk Bold and adopt the new tagline ([#82](https://github.com/sqlstack-io/sqlload/issues/82)) ([1967ddb](https://github.com/sqlstack-io/sqlload/commit/1967ddb61a1de1ca4bc9d2cbb32dc4e1d7aaaea2))

## [0.19.0](https://github.com/sqlstack-io/sqlload/compare/v0.18.0...v0.19.0) (2026-11-07)


### Features

* **cdc:** copy tables that join a streaming source alone ([#77](https://github.com/sqlstack-io/sqlload/issues/77)) ([3956117](https://github.com/sqlstack-io/sqlload/commit/395611710401c1661b316999633769d793e25835))


### Documentation

* **site:** document Postgres CDC schema changes in 0.18.0 ([#78](https://github.com/sqlstack-io/sqlload/issues/78)) ([ae3ea81](https://github.com/sqlstack-io/sqlload/commit/ae3ea8118a76590cf12c8e0d85589638d9ca55eb))

## [0.18.0](https://github.com/sqlstack-io/sqlload/compare/v0.17.0...v0.18.0) (2026-11-07)


### Features

* **cdc:** load source schema changes while streaming ([#76](https://github.com/sqlstack-io/sqlload/issues/76)) ([e5a551f](https://github.com/sqlstack-io/sqlload/commit/e5a551f501c06ab72f71b96717f522968daa8e56))


### Bug Fixes

* **postgres:** show what Postgres said when it refuses a statement ([#75](https://github.com/sqlstack-io/sqlload/issues/75)) ([64c7fc4](https://github.com/sqlstack-io/sqlload/commit/64c7fc40c400da1fb4c149c3ff959c97cb7826f5))


### Documentation

* **site:** add the Postgres CDC source page ([#73](https://github.com/sqlstack-io/sqlload/issues/73)) ([b5da2be](https://github.com/sqlstack-io/sqlload/commit/b5da2be560948c7ae66f6a5e3f9211e687cf5e7e))

## [0.17.0](https://github.com/sqlstack-io/sqlload/compare/v0.16.0...v0.17.0) (2026-11-07)


### Features

* **cdc:** spill large transactions and batches to local disk ([#70](https://github.com/sqlstack-io/sqlload/issues/70)) ([04dbe02](https://github.com/sqlstack-io/sqlload/commit/04dbe02835267a55497a015b5e2d796cbd343dee))


### Bug Fixes

* **cdc:** apply a relation message at its place in the transaction ([#72](https://github.com/sqlstack-io/sqlload/issues/72)) ([c4d1f71](https://github.com/sqlstack-io/sqlload/commit/c4d1f71abb0c00b74851f71cdca41fdfab335650))

## [0.16.0](https://github.com/sqlstack-io/sqlload/compare/v0.15.0...v0.16.0) (2026-11-07)


### Features

* **cdc:** Postgres change data capture into DuckDB and Snowflake (slice 1) ([#68](https://github.com/sqlstack-io/sqlload/issues/68)) ([efaede4](https://github.com/sqlstack-io/sqlload/commit/efaede4e335a12b581b41ebfc199cb413d7a3ca3))

## [0.15.0](https://github.com/sqlstack-io/sqlload/compare/v0.14.0...v0.15.0) (2026-11-07)


### ⚠ BREAKING CHANGES

* **cli:** sqlload state is now sqlload logged-state, with no alias. Replace sqlload state show|verify|reconcile|reset with sqlload logged-state show|verify|reconcile|reset.

### Features

* **cli:** rename sqlload state to sqlload logged-state ([#67](https://github.com/sqlstack-io/sqlload/issues/67)) ([78f7152](https://github.com/sqlstack-io/sqlload/commit/78f715213d9bb01451114ff21a0e231fa6cbc997))


### Documentation

* rewrite the README ([#55](https://github.com/sqlstack-io/sqlload/issues/55)) ([2df26d2](https://github.com/sqlstack-io/sqlload/commit/2df26d2027d6bac1ba1e5f545a022ffa62df23bc))
* **site:** add the Databricks target page and list Databricks as supported ([#66](https://github.com/sqlstack-io/sqlload/issues/66)) ([9a940f0](https://github.com/sqlstack-io/sqlload/commit/9a940f03ed97573f5a25bfa2b2948f9ae04c25f4))
* **site:** add the SQLLoad website and documentation ([#63](https://github.com/sqlstack-io/sqlload/issues/63)) ([6f232e2](https://github.com/sqlstack-io/sqlload/commit/6f232e269de9276e0c96914d1d9b756114ac2633))

## [0.14.0](https://github.com/sqlstack-io/sqlload/compare/v0.13.0...v0.14.0) (2026-11-06)


### Features

* **contract:** diff --source compares what each source would load with its live table ([#61](https://github.com/sqlstack-io/sqlload/issues/61)) ([c5a39d7](https://github.com/sqlstack-io/sqlload/commit/c5a39d7168cad47f884cec846e9fe5c7e908ccf1))
* **databricks:** Databricks SQL warehouse target through a Unity Catalog volume ([#64](https://github.com/sqlstack-io/sqlload/issues/64)) ([9e5dcfd](https://github.com/sqlstack-io/sqlload/commit/9e5dcfd32ec8cf973f21873704941d227b96b26f))

## [0.13.0](https://github.com/sqlstack-io/sqlload/compare/v0.12.0...v0.13.0) (2026-11-06)


### Features

* **contract:** compare files targets and report drift with --all-files ([#58](https://github.com/sqlstack-io/sqlload/issues/58)) ([6ff9802](https://github.com/sqlstack-io/sqlload/commit/6ff98029c3aaa0c9256ce6222866b9051d347573))

## [0.12.0](https://github.com/sqlstack-io/sqlload/compare/v0.11.1...v0.12.0) (2026-11-06)


### Features

* **cli:** sqlload contract generate proposes and writes declared columns from live tables ([#57](https://github.com/sqlstack-io/sqlload/issues/57)) ([d29f3a5](https://github.com/sqlstack-io/sqlload/commit/d29f3a5b53ac2cbaebe8ca7ad3b3de9185f1b237))


### Bug Fixes

* **snowflake:** copy_to_internal_stage matches staged files by their @~/ names ([#56](https://github.com/sqlstack-io/sqlload/issues/56)) ([804de24](https://github.com/sqlstack-io/sqlload/commit/804de2498cc46614badbbcda925169f015a51a2a))


### Documentation

* **bench:** publish benchmark results where SQLLoad wins or is at parity ([#53](https://github.com/sqlstack-io/sqlload/issues/53)) ([8a26279](https://github.com/sqlstack-io/sqlload/commit/8a2627981372571a591db25b00af0e4d96db4c38))

## [0.11.1](https://github.com/sqlstack-io/sqlload/compare/v0.11.0...v0.11.1) (2026-11-06)


### Performance Improvements

* **files:** read the schema sample's footers and records a few at a time ([#51](https://github.com/sqlstack-io/sqlload/issues/51)) ([5ab2b9e](https://github.com/sqlstack-io/sqlload/commit/5ab2b9ea263f6791b33740a9ccdcedae33aeb675))

## [0.11.0](https://github.com/sqlstack-io/sqlload/compare/v0.10.0...v0.11.0) (2026-11-06)


### Features

* **duckdb:** DuckDB reads Parquet in S3 or a local folder itself ([#49](https://github.com/sqlstack-io/sqlload/issues/49)) ([07a6510](https://github.com/sqlstack-io/sqlload/commit/07a65104e7d0410f41b1ba0b3b892631e8eab96d))

## [0.10.0](https://github.com/sqlstack-io/sqlload/compare/v0.9.0...v0.10.0) (2026-11-06)


### Features

* **cli:** sqlload contract diff compares declared columns with live tables ([#47](https://github.com/sqlstack-io/sqlload/issues/47)) ([6a097b7](https://github.com/sqlstack-io/sqlload/commit/6a097b7aca943f45072b0286542ed262004aff12))
* **cli:** sqlload copy runs one table between named connections or URIs ([#46](https://github.com/sqlstack-io/sqlload/issues/46)) ([b64c378](https://github.com/sqlstack-io/sqlload/commit/b64c37855a382b10a992ec9406257f4889e069a8))

## [0.9.0](https://github.com/sqlstack-io/sqlload/compare/v0.8.0...v0.9.0) (2026-11-06)


### Features

* **python:** sl.checkpoint commits exactly the rows yielded before it ([#44](https://github.com/sqlstack-io/sqlload/issues/44)) ([4f6fcc9](https://github.com/sqlstack-io/sqlload/commit/4f6fcc973445244108b9935d23cf36fdba1d3787))
* **python:** sl.http paginate and fan_out jobs run in Rust ([#43](https://github.com/sqlstack-io/sqlload/issues/43)) ([18c571f](https://github.com/sqlstack-io/sqlload/commit/18c571fc7cc06a9b06587a3df59c08e5013a419e))

## [0.8.0](https://github.com/sqlstack-io/sqlload/compare/v0.7.0...v0.8.0) (2026-11-06)


### Features

* **python:** flatten listed objects one level into typed columns ([#41](https://github.com/sqlstack-io/sqlload/issues/41)) ([752a452](https://github.com/sqlstack-io/sqlload/commit/752a452f060699bb0037fb8ac3f3e0406105f70c))

## [0.7.0](https://github.com/sqlstack-io/sqlload/compare/v0.6.0...v0.7.0) (2026-11-06)


### ⚠ BREAKING CHANGES

* **loader:** Python tables, files sources, [sources.*.tables] entries and tables named exactly in include need a description (a Python docstring counts), which becomes the table comment; discovered tables take the source's table comment
* **loader:** with new_tables = "skip" or "fail", a [sources.*.tables] entry no longer approves a new table; name it exactly in include
* **cli:** load --reload asks for confirmation and is refused off a terminal; scripts add --yes
* **python:** Python Decimal, date and naive datetime values load as decimal, date and timestamp_ntz instead of text
* **loader:** an inferred column (Python tables, JSON and CSV files) whose values outgrow the table fails instead of widening; set auto_widen = true to widen along bool -> int -> decimal and timestamp_ntz -> timestamp_tz

### Features

* **cli:** load --reload asks for confirmation and is refused off a terminal; scripts add --yes ([e9865d0](https://github.com/sqlstack-io/sqlload/commit/e9865d027b8421a98c5afbcca862e5340de8a19f))
* **loader:** an inferred column (Python tables, JSON and CSV files) whose values outgrow the table fails instead of widening; set auto_widen = true to widen along bool -&gt; int -&gt; decimal and timestamp_ntz -&gt; timestamp_tz ([e9865d0](https://github.com/sqlstack-io/sqlload/commit/e9865d027b8421a98c5afbcca862e5340de8a19f))
* **loader:** Python tables, files sources, [sources.*.tables] entries and tables named exactly in include need a description (a Python docstring counts), which becomes the table comment; discovered tables take the source's table comment ([e9865d0](https://github.com/sqlstack-io/sqlload/commit/e9865d027b8421a98c5afbcca862e5340de8a19f))
* **loader:** with new_tables = "skip" or "fail", a [sources.*.tables] entry no longer approves a new table; name it exactly in include ([e9865d0](https://github.com/sqlstack-io/sqlload/commit/e9865d027b8421a98c5afbcca862e5340de8a19f))
* **python:** Python Decimal, date and naive datetime values load as decimal, date and timestamp_ntz instead of text ([e9865d0](https://github.com/sqlstack-io/sqlload/commit/e9865d027b8421a98c5afbcca862e5340de8a19f))

## [0.6.0](https://github.com/sqlstack-io/sqlload/compare/v0.5.1...v0.6.0) (2026-11-06)


### ⚠ BREAKING CHANGES

* **cli:** plan, apply and load print a new text layout, and a failed plan or failed table is printed on stdout (exit code 1) instead of as `error: ...` on stderr; scripts should use `plan --json` or the exit code

### Features

* **cli:** plan, apply and load output in the sqb plan layout, plan --json, colour and a load tally ([61f5636](https://github.com/sqlstack-io/sqlload/commit/61f56360785384b72709a535ec6a972053fb9358))

## [0.5.1](https://github.com/sqlstack-io/sqlload/compare/v0.5.0...v0.5.1) (2026-11-05)


### Bug Fixes

* **cli:** refuse one cursor range for selected tables with cursors of different types ([#35](https://github.com/sqlstack-io/sqlload/issues/35)) ([da83cb2](https://github.com/sqlstack-io/sqlload/commit/da83cb211afbd2b7350579b7d0a8240a34f09bb3))

## [0.5.0](https://github.com/sqlstack-io/sqlload/compare/v0.4.0...v0.5.0) (2026-11-05)


### ⚠ BREAKING CHANGES

* **cli:** the typed --start-cursor-ts, --start-cursor-int, --end-cursor-ts and --end-cursor-int flags are removed; --start-cursor and --end-cursor take every cursor type
* **cli:** the check alias of sqlload debug is removed; use sqlload debug
* **config:** renamed options with no aliases: batch is now batch_size ("whole" is now "none"), threads and --threads are now concurrency and --concurrency, ${NAME} is now ${ENV:NAME}, and DuckDB path is now database; shaping = "loader" is removed
* **snowflake:** load_method is required on a Snowflake connection and replaces stage; with no load_method the plan fails and names the choices

### Features

* **benchmarks:** comparison suite against dlt and ingestr, and a CI gate on hot-path instruction counts ([#29](https://github.com/sqlstack-io/sqlload/issues/29)) ([0949100](https://github.com/sqlstack-io/sqlload/commit/09491002712511f0c002dd14a2db22e8f92d3fe5))
* **cli:** --select/-s, --exclude, and --start-cursor/--end-cursor typed per table at plan ([73b9fe0](https://github.com/sqlstack-io/sqlload/commit/73b9fe04cc921e906ccb5dcc60039df8d7e3e45d))
* **cli:** the check alias of sqlload debug is removed; use sqlload debug ([0a1fc72](https://github.com/sqlstack-io/sqlload/commit/0a1fc7246ecd99b9f019a8acd377c674dce9d351))
* **cli:** the typed --start-cursor-ts, --start-cursor-int, --end-cursor-ts and --end-cursor-int flags are removed; --start-cursor and --end-cursor take every cursor type ([0a1fc72](https://github.com/sqlstack-io/sqlload/commit/0a1fc7246ecd99b9f019a8acd377c674dce9d351))
* **config:** renamed options with no aliases: batch is now batch_size ("whole" is now "none"), threads and --threads are now concurrency and --concurrency, ${NAME} is now ${ENV:NAME}, and DuckDB path is now database; shaping = "loader" is removed ([73b9fe0](https://github.com/sqlstack-io/sqlload/commit/73b9fe04cc921e906ccb5dcc60039df8d7e3e45d))
* **loader:** per-batch publish for every source and destination ([#24](https://github.com/sqlstack-io/sqlload/issues/24)) ([fe39892](https://github.com/sqlstack-io/sqlload/commit/fe39892e1c5d7627635b4b99f397e89d68ea1ee3))
* **loader:** Snowflake external stage, direct COPY from files, full stage fallback chain ([#25](https://github.com/sqlstack-io/sqlload/issues/25)) ([69e4719](https://github.com/sqlstack-io/sqlload/commit/69e4719dbd5e450be4bba834a2845fea19714993))
* **postgres:** read ahead of the consumer, so Postgres keeps sending while a batch is written ([#27](https://github.com/sqlstack-io/sqlload/issues/27)) ([f455c11](https://github.com/sqlstack-io/sqlload/commit/f455c1161c4ef8c91a23244b30c78ff89b664804))
* **python:** logged state for Python tables (_sqlload_runs, sqlload state) ([#22](https://github.com/sqlstack-io/sqlload/issues/22)) ([d1a16f5](https://github.com/sqlstack-io/sqlload/commit/d1a16f571e9a159187085aec2de1e3a51d32ce5b))
* **python:** Python sources in plan, apply and load ([#21](https://github.com/sqlstack-io/sqlload/issues/21)) ([097a140](https://github.com/sqlstack-io/sqlload/commit/097a140f2984500c5027f34e7c044dc0d5ecfece))
* **python:** sqlload as a native extension package; Python data crosses into Arrow ([#19](https://github.com/sqlstack-io/sqlload/issues/19)) ([9468a60](https://github.com/sqlstack-io/sqlload/commit/9468a608960bc1c2ba07b5b5f72a4040f33f1602))
* **snowflake:** direct loads for every Parquet type, JSON, NDJSON and CSV; TIMESTAMP(9); smaller staged parts uploaded in parallel ([#32](https://github.com/sqlstack-io/sqlload/issues/32)) ([93f963c](https://github.com/sqlstack-io/sqlload/commit/93f963c6ce3ce49a2511b6857384a9a7ec8dc72b))
* **snowflake:** files Snowflake can read are loaded only by its own COPY (hmac masking is the one exception, warned in plan); copy_to_internal_stage uploads files no stage covers unchanged to @~ ([73b9fe0](https://github.com/sqlstack-io/sqlload/commit/73b9fe04cc921e906ccb5dcc60039df8d7e3e45d))
* **snowflake:** load_method is required on a Snowflake connection and replaces stage; with no load_method the plan fails and names the choices ([73b9fe0](https://github.com/sqlstack-io/sqlload/commit/73b9fe04cc921e906ccb5dcc60039df8d7e3e45d))
* **snowflake:** replace, --reload and batches too large for one request stay in SQL on the direct route ([0a1fc72](https://github.com/sqlstack-io/sqlload/commit/0a1fc7246ecd99b9f019a8acd377c674dce9d351))


### Bug Fixes

* **duckdb:** append with INSERT from Arrow, so DuckDB converts and checks JSON and UUIDs itself ([#28](https://github.com/sqlstack-io/sqlload/issues/28)) ([b2c996a](https://github.com/sqlstack-io/sqlload/commit/b2c996a4f9339500c214ed230057807cf4a41b11))
* **files:** a files source drops the loader's own columns from its files (case-insensitive) and notes it in plan ([#23](https://github.com/sqlstack-io/sqlload/issues/23)) ([e7a94b9](https://github.com/sqlstack-io/sqlload/commit/e7a94b9fc3055f64f811136ae8a7971e4953900f))
* **loader:** replace and reload build the table and swap it in, rows written once ([#26](https://github.com/sqlstack-io/sqlload/issues/26)) ([5607505](https://github.com/sqlstack-io/sqlload/commit/5607505bb8dd8a6cc32d8f8fe8eaa71d31fdc5e0))
* **snowflake:** JSON strings keep their quotes when a batch goes through a temporary table (hashed masking) ([0a1fc72](https://github.com/sqlstack-io/sqlload/commit/0a1fc7246ecd99b9f019a8acd377c674dce9d351))


### Performance Improvements

* **postgres:** read large whole tables over two connections in one snapshot, by page range ([#30](https://github.com/sqlstack-io/sqlload/issues/30)) ([a146bce](https://github.com/sqlstack-io/sqlload/commit/a146bce4554ab223942b9ba8fd8f7d9e31272ca3))


### Refactoring

* **adapters:** warehouse adapters modelled on sqlbuild, behind SqlAdapter and TableWriter ([#31](https://github.com/sqlstack-io/sqlload/issues/31)) ([9a7fc09](https://github.com/sqlstack-io/sqlload/commit/9a7fc095ed300209081ac9cd213e5ad9454ccd77))

## [0.4.0](https://github.com/sqlstack-io/sqlload/compare/v0.3.0...v0.4.0) (2026-11-04)


### Features

* **loader:** files sources read NDJSON, JSON and CSV, gzip or zstd compressed ([#18](https://github.com/sqlstack-io/sqlload/issues/18)) ([d12fd41](https://github.com/sqlstack-io/sqlload/commit/d12fd419800195234ca8e505e971483ff7b55141))
* **loader:** files targets - write Parquet to S3 or a directory ([#14](https://github.com/sqlstack-io/sqlload/issues/14)) ([f434e65](https://github.com/sqlstack-io/sqlload/commit/f434e65f25812deca6818f622fdf2b997cb29807))
* sqlload debug - validate config and test every connection ([#16](https://github.com/sqlstack-io/sqlload/issues/16)) ([8113e75](https://github.com/sqlstack-io/sqlload/commit/8113e751d17f2a8d1528f0a4ab1534ee2ad27a1b))

## [0.3.0](https://github.com/sqlstack-io/sqlload/compare/v0.2.0...v0.3.0) (2026-11-04)


### Features

* **loader:** files sources - load Parquet from S3 or a directory ([#12](https://github.com/sqlstack-io/sqlload/issues/12)) ([3978c0a](https://github.com/sqlstack-io/sqlload/commit/3978c0a0c507651ca11c38000e50e393a28f02d2))
* **loader:** hmac column masking keyed by mask_key; normalise cursor flags; guard restarts without a cursor column ([#11](https://github.com/sqlstack-io/sqlload/issues/11)) ([99c88a2](https://github.com/sqlstack-io/sqlload/commit/99c88a2c75fdecc27588ce7d391c2ae7d09d3678))
* **loader:** load Postgres tables into DuckDB and Snowflake ([#8](https://github.com/sqlstack-io/sqlload/issues/8)) ([92be7af](https://github.com/sqlstack-io/sqlload/commit/92be7afc5e87befa4d2878cf38dad70e03a5af62))
* **loader:** write SQL ported from sqlbuild - MERGE for merge, SWAP WITH for Snowflake replace ([#13](https://github.com/sqlstack-io/sqlload/issues/13)) ([18ce209](https://github.com/sqlstack-io/sqlload/commit/18ce2092dc48ada468004fccae536a3656d3879b))

## [0.2.0](https://github.com/sqlstack-io/sqlload/compare/v0.1.0...v0.2.0) (2026-11-03)


### Features

* one sqlload crate with the executable behind a default cli feature; publish it to crates.io ([#5](https://github.com/sqlstack-io/sqlload/issues/5)) ([03582d4](https://github.com/sqlstack-io/sqlload/commit/03582d4e24d3f48f2c5c1dd03c4321948d0a68d0))


### Bug Fixes

* commit Kafka offsets only after Snowpipe reports the files loaded ([#7](https://github.com/sqlstack-io/sqlload/issues/7)) ([efecf14](https://github.com/sqlstack-io/sqlload/commit/efecf142110ba7b56f1813bff7c0f7be065a4323))

## [0.1.0](https://github.com/sqlstack-io/sqlload/compare/v0.0.1...v0.1.0) (2026-11-03)


### Features

* Kafka to Snowflake exporter ([0ab6749](https://github.com/sqlstack-io/sqlload/commit/0ab67491e5b598b2e1d7028ea9d5a72abf9b676d))
