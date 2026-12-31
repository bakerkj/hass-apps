# Changelog

## [0.0.13](https://github.com/bakerkj/hass-apps/compare/signalk_bridge-v0.0.12...signalk_bridge-v0.0.13) (2026-12-31)


### Miscellaneous Chores

* **base:** bring addons green on HA base 3.25 ([#718](https://github.com/bakerkj/hass-apps/issues/718)) ([5f57931](https://github.com/bakerkj/hass-apps/commit/5f5793135cb253cea047d077905a9cc79a5aba5c))

## [0.0.12](https://github.com/bakerkj/hass-apps/compare/signalk_bridge-v0.0.11...signalk_bridge-v0.0.12) (2026-12-19)


### Bug Fixes

* **ci:** coordinate ffmpeg apt pin with the ubuntu-26 runner bump ([#526](https://github.com/bakerkj/hass-apps/issues/526)) ([960ce86](https://github.com/bakerkj/hass-apps/commit/960ce865ef86629d5274461bfb4b15371b025117))


### Miscellaneous Chores

* **deps:** apk wave bump (python3=3.14.11-r0, nginx, ffmpeg, docker-cli, ...) without .python-version ([#684](https://github.com/bakerkj/hass-apps/issues/684)) ([20dcea5](https://github.com/bakerkj/hass-apps/commit/20dcea5b175c46fbe30a8d03d22e48e0c8c60779))
* **deps:** combined apk bump — python3 3.14.10-r1 + curl 8.23.0-r0 ([#614](https://github.com/bakerkj/hass-apps/issues/614)) ([19198ca](https://github.com/bakerkj/hass-apps/commit/19198caafa73aefa62b681751ce6b3c29a883f46))
* **deps:** update alpine apk packages ([#544](https://github.com/bakerkj/hass-apps/issues/544)) ([130ecf0](https://github.com/bakerkj/hass-apps/commit/130ecf06be12e5b15a9efcc6c65bf73763b22ca7))
* **deps:** update alpine apk packages ([#639](https://github.com/bakerkj/hass-apps/issues/639)) ([89edde4](https://github.com/bakerkj/hass-apps/commit/89edde4ac43864b61eed176c16d6185937aa3238))
* **deps:** update dependency python3 to v3.14.10-r2 ([#658](https://github.com/bakerkj/hass-apps/issues/658)) ([d25e12f](https://github.com/bakerkj/hass-apps/commit/d25e12ffeb51e8830a1eca3c787e19de6353b63f))
* **deps:** update dependency python3 to v3.14.7-r0 ([#451](https://github.com/bakerkj/hass-apps/issues/451)) ([dccea21](https://github.com/bakerkj/hass-apps/commit/dccea21b978d96bc394dc60e21f3ff6c48116636))
* **deps:** update dependency python3 to v3.14.7-r1 ([#468](https://github.com/bakerkj/hass-apps/issues/468)) ([0eaea96](https://github.com/bakerkj/hass-apps/commit/0eaea9631fbc1facb14fb451e9efc7effdd2ec9f))
* **deps:** update dependency uv to v0.11.19-r1 ([#597](https://github.com/bakerkj/hass-apps/issues/597)) ([cdafe94](https://github.com/bakerkj/hass-apps/commit/cdafe947cb4ea9eed07f1cd7b8eec2ca8ddf6ed2))

## [0.0.11](https://github.com/bakerkj/hass-apps/compare/signalk_bridge-v0.0.10...signalk_bridge-v0.0.11) (2026-08-09)


### Bug Fixes

* **signalk_bridge:** stop doubling friendly_name on sole-slot devices ([#447](https://github.com/bakerkj/hass-apps/issues/447)) ([70227e8](https://github.com/bakerkj/hass-apps/commit/70227e804cb512a1049d9cc468115f5a1dec1b75))

## [0.0.10](https://github.com/bakerkj/hass-apps/compare/signalk_bridge-v0.0.9...signalk_bridge-v0.0.10) (2026-08-08)


### Features

* **signalk_bridge:** re-announce discovery on signature change; spelled-out AIS attrs ([#437](https://github.com/bakerkj/hass-apps/issues/437)) ([9f5baeb](https://github.com/bakerkj/hass-apps/commit/9f5baebfa7724c0e687a1fa22b42f5800dc4ef41))

## [0.0.9](https://github.com/bakerkj/hass-apps/compare/signalk_bridge-v0.0.8...signalk_bridge-v0.0.9) (2026-08-07)


### Bug Fixes

* **signalk_bridge:** route WS deltas by self URN and stop deduping state on unchanged values ([#431](https://github.com/bakerkj/hass-apps/issues/431)) ([40bbe96](https://github.com/bakerkj/hass-apps/commit/40bbe9679ba809eccbc97ac041fe494754d787b7))

## [0.0.8](https://github.com/bakerkj/hass-apps/compare/signalk_bridge-v0.0.7...signalk_bridge-v0.0.8) (2026-08-07)


### Bug Fixes

* **signalk_bridge:** publish_path_overrides schema — list of objects, not wildcard-key dict ([#422](https://github.com/bakerkj/hass-apps/issues/422)) ([4476d14](https://github.com/bakerkj/hass-apps/commit/4476d14a629cb95c4baacdb03be655afef443c6e))

## [0.0.7](https://github.com/bakerkj/hass-apps/compare/signalk_bridge-v0.0.6...signalk_bridge-v0.0.7) (2026-08-07)


### Features

* **signalk_bridge:** AIS target support ([#414](https://github.com/bakerkj/hass-apps/issues/414)) ([d905e16](https://github.com/bakerkj/hass-apps/commit/d905e169e09fa210a2747289b34104402d367d13))
* **signalk_bridge:** N2K fleet health + DSC/MOB safety alarms + AIS orphan reap ([#416](https://github.com/bakerkj/hass-apps/issues/416)) ([f9e250d](https://github.com/bakerkj/hass-apps/commit/f9e250d0d3ab35e314f8e699b6d76259fe99c755))
* **signalk_bridge:** WS delta subscription + per-path publish rate limiter ([#413](https://github.com/bakerkj/hass-apps/issues/413)) ([a3003c5](https://github.com/bakerkj/hass-apps/commit/a3003c5216729ccdcb6c05c311dea2095782dd2c))


### Code Refactoring

* **signalk_bridge:** asyncio chassis (aiohttp + aiomqtt) ([#410](https://github.com/bakerkj/hass-apps/issues/410)) ([27c2357](https://github.com/bakerkj/hass-apps/commit/27c235772765ceb992ed1e259a056826eab644b8))

## [0.0.6](https://github.com/bakerkj/hass-apps/compare/signalk_bridge-v0.0.5...signalk_bridge-v0.0.6) (2026-08-03)


### Features

* **signalk_bridge:** adaptive staleness detection (device-gone → unavailable) ([#397](https://github.com/bakerkj/hass-apps/issues/397)) ([d37ddc4](https://github.com/bakerkj/hass-apps/commit/d37ddc4e1e1857173541f9cb2d51fca5a469cdcb))
* **signalk_bridge:** map remaining Victron MPPT solar values ([#399](https://github.com/bakerkj/hass-apps/issues/399)) ([d0365e1](https://github.com/bakerkj/hass-apps/commit/d0365e196a1fabc46705707878b1bcb8bba57d26))
* **signalk_bridge:** surface every value (full audit + publish_unmapped) ([#401](https://github.com/bakerkj/hass-apps/issues/401)) ([68b717f](https://github.com/bakerkj/hass-apps/commit/68b717fa73c939e241c37c074aaff4a14587d5ab))

## [0.0.5](https://github.com/bakerkj/hass-apps/compare/signalk_bridge-v0.0.4...signalk_bridge-v0.0.5) (2026-08-02)


### Features

* **signalk_bridge:** map waypoint/course, autopilot target, water current ([#395](https://github.com/bakerkj/hass-apps/issues/395)) ([bb0c3b1](https://github.com/bakerkj/hass-apps/commit/bb0c3b1f859efdddf5cd84623ad678d6629f6ca1))


### Bug Fixes

* **signalk_bridge:** collapse duplicated instance-vs-label ("Solar Solar" -&gt; "Solar") ([#391](https://github.com/bakerkj/hass-apps/issues/391)) ([d74a15e](https://github.com/bakerkj/hass-apps/commit/d74a15e3aeaf07e28cbf540e442625d6de1fe02b))

## [0.0.4](https://github.com/bakerkj/hass-apps/compare/signalk_bridge-v0.0.3...signalk_bridge-v0.0.4) (2026-07-31)


### Features

* **signalk_bridge:** Victron parity for tanks, battery power, MPPT state ([#382](https://github.com/bakerkj/hass-apps/issues/382)) ([a01a54b](https://github.com/bakerkj/hass-apps/commit/a01a54b1ce0d76e147c25439bc72f4de829e7dad))

## [0.0.3](https://github.com/bakerkj/hass-apps/compare/signalk_bridge-v0.0.2...signalk_bridge-v0.0.3) (2026-07-31)


### Features

* **signalk_bridge:** add suppress_paths + suppress_primary_on_fanout options ([#381](https://github.com/bakerkj/hass-apps/issues/381)) ([470d41f](https://github.com/bakerkj/hass-apps/commit/470d41fed1ef78d95d85606d0507f424df296597))
* **signalk_bridge:** fan out multi-source paths to per-source entities ([#376](https://github.com/bakerkj/hass-apps/issues/376)) ([5f67a92](https://github.com/bakerkj/hass-apps/commit/5f67a920aec34e21d37c4f15714b9604b85edbdd))


### Code Refactoring

* **tests:** let Dockerfile BUILD_FROM default be the single base pin ([#355](https://github.com/bakerkj/hass-apps/issues/355)) ([55c1efd](https://github.com/bakerkj/hass-apps/commit/55c1efd30e1650e08d687d671260b171d359e6b5))

## [0.0.2](https://github.com/bakerkj/hass-apps/compare/signalk_bridge-v0.0.1...signalk_bridge-v0.0.2) (2026-07-26)


### Features

* **signalk_bridge:** add Signal K to Home Assistant MQTT bridge add-on ([6524fe4](https://github.com/bakerkj/hass-apps/commit/6524fe411577eb82c81bf912636b6a930b3eed76))
* **signalk_bridge:** add Signal K to Home Assistant MQTT bridge add-on ([deb8124](https://github.com/bakerkj/hass-apps/commit/deb812474929135a6d78d05275cc9cef6fd6e393))


### Tests

* **signalk_bridge:** run the e2e against the real add-on container ([4b005a8](https://github.com/bakerkj/hass-apps/commit/4b005a8a0bb69aec2a96b01221b6c29f51ac1dae))
* **signalk_bridge:** run the e2e against the real add-on container ([0586bd9](https://github.com/bakerkj/hass-apps/commit/0586bd90535e8903a01af058a6eb34c132d8264f))

## Changelog
