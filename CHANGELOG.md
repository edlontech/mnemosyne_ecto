# Changelog

## [0.7.0-rc.1](https://github.com/edlontech/mnemosyne_ecto/compare/mnemosyne_ecto-v0.7.0-rc.0...mnemosyne_ecto-v0.7.0-rc.1) (2026-12-15)


### Features

* **decay:** index deadlines and prune expired nodes in bounded batches ([4529d1e](https://github.com/edlontech/mnemosyne_ecto/commit/4529d1ec108fa63743b89f1cf281491aa1c36fb8))

## [0.7.0-rc.0](https://github.com/edlontech/mnemosyne_ecto/compare/mnemosyne_ecto-v0.6.0...mnemosyne_ecto-v0.7.0-rc.0) (2026-12-15)


### Features

* **backend:** expose caller-owned batches and atomic access increments ([6a9cbca](https://github.com/edlontech/mnemosyne_ecto/commit/6a9cbca159c985e0633e95f0ead44dd8142200d4))
* **backend:** serve graph adjacency from verified V3 edges ([970fb1e](https://github.com/edlontech/mnemosyne_ecto/commit/970fb1e92fc5471ab203bb4b0c96d4d38cd62749))
* **edges:** add scoped bulk adjacency and transfer operations ([9bdfe50](https://github.com/edlontech/mnemosyne_ecto/commit/9bdfe502bde59975dbde813599adcea4795f2374))
* **ingestion:** commit scoped owners, receipts and maintenance work atomically ([87ad8a1](https://github.com/edlontech/mnemosyne_ecto/commit/87ad8a11a8e62b3b0e30e5b04a19f1a169ea7c02))
* **maintenance:** atomically revalidate and merge graph pairs ([b5bdf96](https://github.com/edlontech/mnemosyne_ecto/commit/b5bdf96f860eb24f721301e4099a88c5f7484f24))
* **maintenance:** lease scoped work and fence stale acknowledgements ([35f10c5](https://github.com/edlontech/mnemosyne_ecto/commit/35f10c52f79582e9ba620fe5a9e883477c4ed2a6))
* **maintenance:** rank scoped intent and shared-tag neighbors in SQL ([81dd221](https://github.com/edlontech/mnemosyne_ecto/commit/81dd221a9310dca39160f96206b3df0fc80e522a))
* **migrations:** add scoped V3 edges, keys and pending work ([e88b980](https://github.com/edlontech/mnemosyne_ecto/commit/e88b9809a88f80b1aedd6bf17daf5eb6b564eeaf))
* **migrations:** backfill and verify graph storage in resumable pages ([0f2d63c](https://github.com/edlontech/mnemosyne_ecto/commit/0f2d63c4ff2c3457743892b4761949c599e46e77))
* **tags:** index lexical keys and elect scoped exact owners ([82f7936](https://github.com/edlontech/mnemosyne_ecto/commit/82f79368e84569117ece956c75aa78c29a4c7103))
* **tags:** query bounded lexical merge evidence ([f7ba0a0](https://github.com/edlontech/mnemosyne_ecto/commit/f7ba0a0742e406d435a1a83f0f7ede23b7cc15e1))


### Bug Fixes

* **maintenance:** isolate revision writes from vector indexes ([0e973e7](https://github.com/edlontech/mnemosyne_ecto/commit/0e973e781e30321882d29c98e85d8cfe846ddc9c))
* **maintenance:** share the scope lock in validation and clean up review findings ([88b741c](https://github.com/edlontech/mnemosyne_ecto/commit/88b741cc55b28ce4ad7c91803b25577c58142726))


### Performance Improvements

* **maintenance:** guard bounded hydration and measure hub merges ([d72644c](https://github.com/edlontech/mnemosyne_ecto/commit/d72644c895455d715f1f5a569f41a2effef827ab))

## [0.6.0](https://github.com/edlontech/mnemosyne_ecto/compare/mnemosyne_ecto-v0.5.1...mnemosyne_ecto-v0.6.0) (2026-12-11)


### Features

* **backend:** support mnemosyne 0.11 with get_nearest_nodes and get_tags_by_labels ([3c31ccc](https://github.com/edlontech/mnemosyne_ecto/commit/3c31ccc2fb9f9fe65ac70ab5d75ef56a0137b1fe))

## [0.5.1](https://github.com/edlontech/mnemosyne_ecto/compare/mnemosyne_ecto-v0.5.0...mnemosyne_ecto-v0.5.1) (2026-12-09)


### Bug Fixes

* **serializer:** persist tag aliases and normalize created_at for mnemosyne 0.10 ([1411fd1](https://github.com/edlontech/mnemosyne_ecto/commit/1411fd1e4f6ff6d650ab779326603ea99e213079))

## [0.5.0](https://github.com/edlontech/mnemosyne_ecto/compare/mnemosyne_ecto-v0.4.1...mnemosyne_ecto-v0.5.0) (2026-11-13)


### ⚠ BREAKING CHANGES

* **deps:** You need to change the Sqlite vec extension

### Bug Fixes

* **backend:** run KNN per query and tag vector in find_candidates ([215933d](https://github.com/edlontech/mnemosyne_ecto/commit/215933ddb504145767318a03a9ec8dd4e58925f8))
* **deps:** Updated mnemosyne and inlined sqlvec ([ad15f8f](https://github.com/edlontech/mnemosyne_ecto/commit/ad15f8fca188d59b64c3b9cfc1b12d55c7afdaf9))

## [0.4.1](https://github.com/edlontech/mnemosyne_ecto/compare/mnemosyne_ecto-v0.4.0...mnemosyne_ecto-v0.4.1) (2026-10-14)


### Bug Fixes

* **nodes-update:** Fixed nodes update in the case of a intention merge ([d0e978a](https://github.com/edlontech/mnemosyne_ecto/commit/d0e978a934d01292526fea4c06faf3e9013c4ae3))

## [0.4.0](https://github.com/edlontech/mnemosyne_ecto/compare/mnemosyne_ecto-v0.3.0...mnemosyne_ecto-v0.4.0) (2026-09-25)


### Features

* Added support to forget ingestion ([00a3222](https://github.com/edlontech/mnemosyne_ecto/commit/00a32220d02561e55ab60e8cc9941530fb598b2a))

## [0.3.0](https://github.com/edlontech/mnemosyne_ecto/compare/mnemosyne_ecto-v0.2.0...mnemosyne_ecto-v0.3.0) (2026-09-21)


### Features

* persist audience and custom metadata ([4a18f52](https://github.com/edlontech/mnemosyne_ecto/commit/4a18f5201bcf3d501a0dd050ffb910ea7f1f0f3e))

## [0.2.0](https://github.com/edlontech/mnemosyne_ecto/compare/mnemosyne_ecto-v0.0.1...mnemosyne_ecto-v0.2.0) (2026-08-26)


### Features

* **backend:** commit durable ingestions atomically ([7f97bc3](https://github.com/edlontech/mnemosyne_ecto/commit/7f97bc398f627371effb831891dee1129a6d0be8))
* Migrated from mnemosyne_postgres ([d25ee7c](https://github.com/edlontech/mnemosyne_ecto/commit/d25ee7c58d450e85e7defd54a0e8f0f0a7abb3e8))
* **storage:** add durable ingestion records ([50f97ca](https://github.com/edlontech/mnemosyne_ecto/commit/50f97cac9b6b9cd72ab9ac25c905946b4d26359c))
* **telemetry:** instrument ingestion persistence ([a4fb472](https://github.com/edlontech/mnemosyne_ecto/commit/a4fb4721cd1e9bd91af64dffd11e1b3e7f8f3a85))


### Bug Fixes

* **backend:** recover SQLite ingestion races ([da11eab](https://github.com/edlontech/mnemosyne_ecto/commit/da11eabe235866b8a6ddb7f2d352cd48d50bfff5))
* Don't warn on missing postgres/sqlite3 ([a97077f](https://github.com/edlontech/mnemosyne_ecto/commit/a97077fe852d38b5cefadbe5047ed3c121bb25bd))
