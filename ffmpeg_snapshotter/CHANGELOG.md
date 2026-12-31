# Changelog

## [0.8.20](https://github.com/bakerkj/hass-apps/compare/ffmpeg_snapshotter-v0.8.19...ffmpeg_snapshotter-v0.8.20) (2026-12-31)


### Miscellaneous Chores

* **base:** bring addons green on HA base 3.25 ([#718](https://github.com/bakerkj/hass-apps/issues/718)) ([5f57931](https://github.com/bakerkj/hass-apps/commit/5f5793135cb253cea047d077905a9cc79a5aba5c))

## [0.8.19](https://github.com/bakerkj/hass-apps/compare/ffmpeg_snapshotter-v0.8.18...ffmpeg_snapshotter-v0.8.19) (2026-12-19)


### Miscellaneous Chores

* **deps:** apk wave bump (python3=3.14.11-r0, nginx, ffmpeg, docker-cli, ...) without .python-version ([#684](https://github.com/bakerkj/hass-apps/issues/684)) ([20dcea5](https://github.com/bakerkj/hass-apps/commit/20dcea5b175c46fbe30a8d03d22e48e0c8c60779))

## [0.8.18](https://github.com/bakerkj/hass-apps/compare/ffmpeg_snapshotter-v0.8.17...ffmpeg_snapshotter-v0.8.18) (2026-12-04)


### Miscellaneous Chores

* **deps:** combined apk bump — python3 3.14.10-r1 + curl 8.23.0-r0 ([#614](https://github.com/bakerkj/hass-apps/issues/614)) ([19198ca](https://github.com/bakerkj/hass-apps/commit/19198caafa73aefa62b681751ce6b3c29a883f46))
* **deps:** update alpine apk packages ([#676](https://github.com/bakerkj/hass-apps/issues/676)) ([0f629fb](https://github.com/bakerkj/hass-apps/commit/0f629fb2a1fc9dadb14cb83a88944b34fc3ca248))
* **deps:** update dependency python3 to v3.14.10-r2 ([#658](https://github.com/bakerkj/hass-apps/issues/658)) ([d25e12f](https://github.com/bakerkj/hass-apps/commit/d25e12ffeb51e8830a1eca3c787e19de6353b63f))

## [0.8.17](https://github.com/bakerkj/hass-apps/compare/ffmpeg_snapshotter-v0.8.16...ffmpeg_snapshotter-v0.8.17) (2026-10-25)


### Miscellaneous Chores

* **deps:** update alpine apk packages ([#544](https://github.com/bakerkj/hass-apps/issues/544)) ([130ecf0](https://github.com/bakerkj/hass-apps/commit/130ecf06be12e5b15a9efcc6c65bf73763b22ca7))
* **deps:** update dependency ffmpeg to v8.1.3-r0 ([#602](https://github.com/bakerkj/hass-apps/issues/602)) ([1010a60](https://github.com/bakerkj/hass-apps/commit/1010a60ad6a2c2adb6c734ac4dd8ae5f4b86c82c))
* **deps:** update dependency python3 to v3.14.7-r0 ([#451](https://github.com/bakerkj/hass-apps/issues/451)) ([dccea21](https://github.com/bakerkj/hass-apps/commit/dccea21b978d96bc394dc60e21f3ff6c48116636))
* **deps:** update dependency python3 to v3.14.7-r1 ([#468](https://github.com/bakerkj/hass-apps/issues/468)) ([0eaea96](https://github.com/bakerkj/hass-apps/commit/0eaea9631fbc1facb14fb451e9efc7effdd2ec9f))

## [0.8.16](https://github.com/bakerkj/hass-apps/compare/ffmpeg_snapshotter-v0.8.15...ffmpeg_snapshotter-v0.8.16) (2026-08-08)


### Bug Fixes

* never join paho's network thread on any shutdown path ([#444](https://github.com/bakerkj/hass-apps/issues/444)) ([bdc2c02](https://github.com/bakerkj/hass-apps/commit/bdc2c025aa644eb37f79f346130ba0e148546f23))


### Miscellaneous Chores

* **deps:** update dependency mesa-va-gallium to v26.1.6-r0 ([#377](https://github.com/bakerkj/hass-apps/issues/377)) ([bc9ad29](https://github.com/bakerkj/hass-apps/commit/bc9ad293e73a02654200ff5244c232e970117691))

## [0.8.15](https://github.com/bakerkj/hass-apps/compare/ffmpeg_snapshotter-v0.8.14...ffmpeg_snapshotter-v0.8.15) (2026-07-24)


### Miscellaneous Chores

* **deps:** update pre-commit hook astral-sh/ruff-pre-commit to v0.16.0 ([#331](https://github.com/bakerkj/hass-apps/issues/331)) ([6cc91f4](https://github.com/bakerkj/hass-apps/commit/6cc91f47b7c17f2b428b41288c403a9a1a3cdac5))

## [0.8.14](https://github.com/bakerkj/hass-apps/compare/ffmpeg_snapshotter-v0.8.13...ffmpeg_snapshotter-v0.8.14) (2026-07-17)


### Miscellaneous Chores

* add per-addon .dockerignore and ship LICENSE in each image ([#302](https://github.com/bakerkj/hass-apps/issues/302)) ([b74f977](https://github.com/bakerkj/hass-apps/commit/b74f977af0ac684e864a88d9fdf64d5f62cef853))
* **deps:** update dependency ffmpeg to v8.1.2-r0 ([#281](https://github.com/bakerkj/hass-apps/issues/281)) ([133a954](https://github.com/bakerkj/hass-apps/commit/133a954456aae439165bcbefacfbe2fae43b6978))
* harden shellcheck config and fix uncovered findings ([#310](https://github.com/bakerkj/hass-apps/issues/310)) ([868e4f2](https://github.com/bakerkj/hass-apps/commit/868e4f26a6a9bbb1d54fdb67e1d187ccec22bc8f))


### Continuous Integration

* **tests:** unify per-addon test jobs under the e2e marker ([#255](https://github.com/bakerkj/hass-apps/issues/255)) ([1cdcd72](https://github.com/bakerkj/hass-apps/commit/1cdcd725b314347777612df3c8ea2473825d5d2c))

## [0.8.13](https://github.com/bakerkj/hass-apps/compare/ffmpeg_snapshotter-v0.8.12...ffmpeg_snapshotter-v0.8.13) (2026-06-20)


### Bug Fixes

* **ffmpeg_snapshotter:** use monotonic clock for publish pacing and rate stats ([#157](https://github.com/bakerkj/hass-apps/issues/157)) ([e4f4f17](https://github.com/bakerkj/hass-apps/commit/e4f4f1718abf10fc890bf4547c3f9c9431a00540))


### Miscellaneous Chores

* **3.14:** drop redundant from __future__ import annotations ([#253](https://github.com/bakerkj/hass-apps/issues/253)) ([4eba832](https://github.com/bakerkj/hass-apps/commit/4eba832ce9136f7e1afc3b9ec9ecd975714eb60c))
* **deps:** update home-assistant base images to v3.24 ([#237](https://github.com/bakerkj/hass-apps/issues/237)) ([a9bf453](https://github.com/bakerkj/hass-apps/commit/a9bf4535753e15c7713530b20fbe836725184838))


### Documentation

* **ffmpeg_snapshotter:** add config screen labels and descriptions ([#164](https://github.com/bakerkj/hass-apps/issues/164)) ([de47aea](https://github.com/bakerkj/hass-apps/commit/de47aeaeaacdcc95d980a5f5bca16d1cd0ed6d7d))


### Code Refactoring

* per-addon test layout ([#239](https://github.com/bakerkj/hass-apps/issues/239)) ([bc5b93b](https://github.com/bakerkj/hass-apps/commit/bc5b93b60f31901d14f3bd0393289946e1eec1f2))

## [0.8.12](https://github.com/bakerkj/hass-apps/compare/ffmpeg_snapshotter-v0.8.11...ffmpeg_snapshotter-v0.8.12) (2026-05-15)


### Features

* publish prebuilt images to GHCR for remaining addons ([#153](https://github.com/bakerkj/hass-apps/issues/153)) ([3dc7225](https://github.com/bakerkj/hass-apps/commit/3dc72252e951af7690ad423d1e41e5c38b3ff242))


### Build System

* use buildkit apk cache mount in addon Dockerfiles ([#149](https://github.com/bakerkj/hass-apps/issues/149)) ([4ffdd60](https://github.com/bakerkj/hass-apps/commit/4ffdd60e064b49de1050eb617604edf04d3cc3f9))


### Continuous Integration

* adopt release-please for monorepo release automation ([#130](https://github.com/bakerkj/hass-apps/issues/130)) ([873c018](https://github.com/bakerkj/hass-apps/commit/873c018662fc5f0b667f11c255ab80c3d1df395a))
