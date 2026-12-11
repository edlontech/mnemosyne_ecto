# Changelog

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
