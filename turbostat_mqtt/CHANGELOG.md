# Changelog

## [0.0.44](https://github.com/bakerkj/hass-apps/compare/turbostat_mqtt-v0.0.43...turbostat_mqtt-v0.0.44) (2026-12-31)


### Miscellaneous Chores

* **base:** bring addons green on HA base 3.25 ([#718](https://github.com/bakerkj/hass-apps/issues/718)) ([5f57931](https://github.com/bakerkj/hass-apps/commit/5f5793135cb253cea047d077905a9cc79a5aba5c))

## [0.0.43](https://github.com/bakerkj/hass-apps/compare/turbostat_mqtt-v0.0.42...turbostat_mqtt-v0.0.43) (2026-12-19)


### Miscellaneous Chores

* **deps:** apk wave bump (python3=3.14.11-r0, nginx, ffmpeg, docker-cli, ...) without .python-version ([#684](https://github.com/bakerkj/hass-apps/issues/684)) ([20dcea5](https://github.com/bakerkj/hass-apps/commit/20dcea5b175c46fbe30a8d03d22e48e0c8c60779))
* **deps:** combined apk bump — python3 3.14.10-r1 + curl 8.23.0-r0 ([#614](https://github.com/bakerkj/hass-apps/issues/614)) ([19198ca](https://github.com/bakerkj/hass-apps/commit/19198caafa73aefa62b681751ce6b3c29a883f46))
* **deps:** update alpine apk packages ([#544](https://github.com/bakerkj/hass-apps/issues/544)) ([130ecf0](https://github.com/bakerkj/hass-apps/commit/130ecf06be12e5b15a9efcc6c65bf73763b22ca7))
* **deps:** update alpine apk packages ([#639](https://github.com/bakerkj/hass-apps/issues/639)) ([89edde4](https://github.com/bakerkj/hass-apps/commit/89edde4ac43864b61eed176c16d6185937aa3238))
* **deps:** update dependency python3 to v3.14.10-r2 ([#658](https://github.com/bakerkj/hass-apps/issues/658)) ([d25e12f](https://github.com/bakerkj/hass-apps/commit/d25e12ffeb51e8830a1eca3c787e19de6353b63f))
* **deps:** update dependency uv to v0.11.19-r1 ([#597](https://github.com/bakerkj/hass-apps/issues/597)) ([cdafe94](https://github.com/bakerkj/hass-apps/commit/cdafe947cb4ea9eed07f1cd7b8eec2ca8ddf6ed2))

## [0.0.42](https://github.com/bakerkj/hass-apps/compare/turbostat_mqtt-v0.0.41...turbostat_mqtt-v0.0.42) (2026-09-05)


### Miscellaneous Chores

* **deps:** update dependency python3 to v3.14.7-r0 ([#451](https://github.com/bakerkj/hass-apps/issues/451)) ([dccea21](https://github.com/bakerkj/hass-apps/commit/dccea21b978d96bc394dc60e21f3ff6c48116636))
* **deps:** update dependency python3 to v3.14.7-r1 ([#468](https://github.com/bakerkj/hass-apps/issues/468)) ([0eaea96](https://github.com/bakerkj/hass-apps/commit/0eaea9631fbc1facb14fb451e9efc7effdd2ec9f))
* **deps:** update dependency util-linux to v2.42.3-r1 ([#496](https://github.com/bakerkj/hass-apps/issues/496)) ([943d2e5](https://github.com/bakerkj/hass-apps/commit/943d2e5ae6b0f040a0d1e3c207ad08dde0ab69f9))

## [0.0.41](https://github.com/bakerkj/hass-apps/compare/turbostat_mqtt-v0.0.40...turbostat_mqtt-v0.0.41) (2026-08-08)


### Code Refactoring

* **turbostat_mqtt:** asyncio + aiomqtt, and split main() into testable parts ([#439](https://github.com/bakerkj/hass-apps/issues/439)) ([df98002](https://github.com/bakerkj/hass-apps/commit/df98002405582b149e4014721ba477d03ef04e5e))


### Tests

* **turbostat_mqtt:** stop the fake turbostat outliving the add-on ([#424](https://github.com/bakerkj/hass-apps/issues/424)) ([1fe4182](https://github.com/bakerkj/hass-apps/commit/1fe418225bb310226fe131be7cd9f288cc6c6f4c))

## [0.0.40](https://github.com/bakerkj/hass-apps/compare/turbostat_mqtt-v0.0.39...turbostat_mqtt-v0.0.40) (2026-08-07)


### Bug Fixes

* **turbostat_mqtt:** exit on SIGTERM instead of hanging until SIGKILL ([#418](https://github.com/bakerkj/hass-apps/issues/418)) ([68ebe5f](https://github.com/bakerkj/hass-apps/commit/68ebe5fb23d5cf4bd89eefc996d64f96a59537c6))


### Miscellaneous Chores

* **deps:** update alpine apk packages to v7.1.5-r0 ([#363](https://github.com/bakerkj/hass-apps/issues/363)) ([6913413](https://github.com/bakerkj/hass-apps/commit/6913413611b554d3fb2949898be55b8ca691295c))

## [0.0.39](https://github.com/bakerkj/hass-apps/compare/turbostat_mqtt-v0.0.38...turbostat_mqtt-v0.0.39) (2026-07-24)


### Miscellaneous Chores

* add per-addon .dockerignore and ship LICENSE in each image ([#302](https://github.com/bakerkj/hass-apps/issues/302)) ([b74f977](https://github.com/bakerkj/hass-apps/commit/b74f977af0ac684e864a88d9fdf64d5f62cef853))
* **deps:** update alpine apk packages to v7.1.4-r0 ([#323](https://github.com/bakerkj/hass-apps/issues/323)) ([6787c25](https://github.com/bakerkj/hass-apps/commit/6787c25e96977d7da7d00f28289dbc5c559038fa))
* **deps:** update pre-commit hook astral-sh/ruff-pre-commit to v0.16.0 ([#331](https://github.com/bakerkj/hass-apps/issues/331)) ([6cc91f4](https://github.com/bakerkj/hass-apps/commit/6cc91f47b7c17f2b428b41288c403a9a1a3cdac5))
* harden shellcheck config and fix uncovered findings ([#310](https://github.com/bakerkj/hass-apps/issues/310)) ([868e4f2](https://github.com/bakerkj/hass-apps/commit/868e4f26a6a9bbb1d54fdb67e1d187ccec22bc8f))

## [0.0.38](https://github.com/bakerkj/hass-apps/compare/turbostat_mqtt-v0.0.37...turbostat_mqtt-v0.0.38) (2026-07-12)


### Features

* **turbostat_mqtt:** publish cpuidle diagnostic counters and consolidate column metadata ([#300](https://github.com/bakerkj/hass-apps/issues/300)) ([7737513](https://github.com/bakerkj/hass-apps/commit/7737513ff72ec0e5761718ed5c5cd19ccd3d7380))

## [0.0.37](https://github.com/bakerkj/hass-apps/compare/turbostat_mqtt-v0.0.36...turbostat_mqtt-v0.0.37) (2026-07-12)


### Miscellaneous Chores

* **deps:** update alpine apk packages to v7.1.3-r0 ([#298](https://github.com/bakerkj/hass-apps/issues/298)) ([0613572](https://github.com/bakerkj/hass-apps/commit/0613572a86e3f3350cbba85fddc101bf53858f78))

## [0.0.36](https://github.com/bakerkj/hass-apps/compare/turbostat_mqtt-v0.0.35...turbostat_mqtt-v0.0.36) (2026-06-23)


### Bug Fixes

* **turbostat_mqtt:** publish LLC/L2 cache references in M/s instead of 1/s ([#274](https://github.com/bakerkj/hass-apps/issues/274)) ([ec155e3](https://github.com/bakerkj/hass-apps/commit/ec155e3b8c65da0a99f8fd0bebcb0140b0cf3215))

## [0.0.35](https://github.com/bakerkj/hass-apps/compare/turbostat_mqtt-v0.0.34...turbostat_mqtt-v0.0.35) (2026-06-23)


### Bug Fixes

* **turbostat_mqtt:** restore LLC/L2 cache columns after upstream rename ([#270](https://github.com/bakerkj/hass-apps/issues/270)) ([b0057d9](https://github.com/bakerkj/hass-apps/commit/b0057d93b6ea464134b19371cfee78e743c5aa20))

## [0.0.34](https://github.com/bakerkj/hass-apps/compare/turbostat_mqtt-v0.0.33...turbostat_mqtt-v0.0.34) (2026-06-20)


### Miscellaneous Chores

* **3.14:** drop redundant from __future__ import annotations ([#253](https://github.com/bakerkj/hass-apps/issues/253)) ([4eba832](https://github.com/bakerkj/hass-apps/commit/4eba832ce9136f7e1afc3b9ec9ecd975714eb60c))
* **deps:** update home-assistant base images to v3.24 ([#237](https://github.com/bakerkj/hass-apps/issues/237)) ([a9bf453](https://github.com/bakerkj/hass-apps/commit/a9bf4535753e15c7713530b20fbe836725184838))


### Code Refactoring

* per-addon test layout ([#239](https://github.com/bakerkj/hass-apps/issues/239)) ([bc5b93b](https://github.com/bakerkj/hass-apps/commit/bc5b93b60f31901d14f3bd0393289946e1eec1f2))

## [0.0.33](https://github.com/bakerkj/hass-apps/compare/turbostat_mqtt-v0.0.32...turbostat_mqtt-v0.0.33) (2026-05-22)


### Bug Fixes

* **turbostat_mqtt:** stop publishing raw sample and entity attributes by default ([#187](https://github.com/bakerkj/hass-apps/issues/187)) ([8c96cef](https://github.com/bakerkj/hass-apps/commit/8c96cef1a2a4f51a614701fdd37e0c2e0bff4255))
* **turbostat_mqtt:** use monotonic clock for restart debounce and stall watchdogs ([#160](https://github.com/bakerkj/hass-apps/issues/160)) ([1b222b8](https://github.com/bakerkj/hass-apps/commit/1b222b8ff063cd0cdda616a53f6926b6efdcffad))


### Documentation

* **turbostat_mqtt:** add config screen labels and descriptions ([#167](https://github.com/bakerkj/hass-apps/issues/167)) ([e76caae](https://github.com/bakerkj/hass-apps/commit/e76caae1338aa6b2c70bd2e7a66076ff997365a8))

## [0.0.32](https://github.com/bakerkj/hass-apps/compare/turbostat_mqtt-v0.0.31...turbostat_mqtt-v0.0.32) (2026-05-15)


### Features

* publish prebuilt images to GHCR for remaining addons ([#153](https://github.com/bakerkj/hass-apps/issues/153)) ([3dc7225](https://github.com/bakerkj/hass-apps/commit/3dc72252e951af7690ad423d1e41e5c38b3ff242))


### Build System

* use buildkit apk cache mount in addon Dockerfiles ([#149](https://github.com/bakerkj/hass-apps/issues/149)) ([4ffdd60](https://github.com/bakerkj/hass-apps/commit/4ffdd60e064b49de1050eb617604edf04d3cc3f9))


### Continuous Integration

* adopt release-please for monorepo release automation ([#130](https://github.com/bakerkj/hass-apps/issues/130)) ([873c018](https://github.com/bakerkj/hass-apps/commit/873c018662fc5f0b667f11c255ab80c3d1df395a))
