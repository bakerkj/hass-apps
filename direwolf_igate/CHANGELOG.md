# Changelog

## [0.0.8](https://github.com/bakerkj/hass-apps/compare/direwolf_igate-v0.0.7...direwolf_igate-v0.0.8) (2026-12-31)


### Miscellaneous Chores

* **base:** bring addons green on HA base 3.25 ([#718](https://github.com/bakerkj/hass-apps/issues/718)) ([5f57931](https://github.com/bakerkj/hass-apps/commit/5f5793135cb253cea047d077905a9cc79a5aba5c))

## [0.0.7](https://github.com/bakerkj/hass-apps/compare/direwolf_igate-v0.0.6...direwolf_igate-v0.0.7) (2026-12-19)


### Miscellaneous Chores

* **deps:** apk wave bump (python3=3.14.11-r0, nginx, ffmpeg, docker-cli, ...) without .python-version ([#684](https://github.com/bakerkj/hass-apps/issues/684)) ([20dcea5](https://github.com/bakerkj/hass-apps/commit/20dcea5b175c46fbe30a8d03d22e48e0c8c60779))
* **deps:** combined apk bump — python3 3.14.10-r1 + curl 8.23.0-r0 ([#614](https://github.com/bakerkj/hass-apps/issues/614)) ([19198ca](https://github.com/bakerkj/hass-apps/commit/19198caafa73aefa62b681751ce6b3c29a883f46))
* **deps:** update alpine apk packages ([#544](https://github.com/bakerkj/hass-apps/issues/544)) ([130ecf0](https://github.com/bakerkj/hass-apps/commit/130ecf06be12e5b15a9efcc6c65bf73763b22ca7))
* **deps:** update alpine apk packages ([#639](https://github.com/bakerkj/hass-apps/issues/639)) ([89edde4](https://github.com/bakerkj/hass-apps/commit/89edde4ac43864b61eed176c16d6185937aa3238))
* **deps:** update dependency python3 to v3.14.10-r2 ([#658](https://github.com/bakerkj/hass-apps/issues/658)) ([d25e12f](https://github.com/bakerkj/hass-apps/commit/d25e12ffeb51e8830a1eca3c787e19de6353b63f))
* **deps:** update dependency python3 to v3.14.7-r0 ([#451](https://github.com/bakerkj/hass-apps/issues/451)) ([dccea21](https://github.com/bakerkj/hass-apps/commit/dccea21b978d96bc394dc60e21f3ff6c48116636))
* **deps:** update dependency python3 to v3.14.7-r1 ([#468](https://github.com/bakerkj/hass-apps/issues/468)) ([0eaea96](https://github.com/bakerkj/hass-apps/commit/0eaea9631fbc1facb14fb451e9efc7effdd2ec9f))
* **deps:** update dependency uv to v0.11.19-r1 ([#597](https://github.com/bakerkj/hass-apps/issues/597)) ([cdafe94](https://github.com/bakerkj/hass-apps/commit/cdafe947cb4ea9eed07f1cd7b8eec2ca8ddf6ed2))

## [0.0.6](https://github.com/bakerkj/hass-apps/compare/direwolf_igate-v0.0.5...direwolf_igate-v0.0.6) (2026-08-08)


### Bug Fixes

* **direwolf_igate:** bound the shutdown so a deaf broker cannot cost us SIGKILL ([#436](https://github.com/bakerkj/hass-apps/issues/436)) ([793c5c5](https://github.com/bakerkj/hass-apps/commit/793c5c55ee506993c84e65bc9869788b0c355380))

## [0.0.5](https://github.com/bakerkj/hass-apps/compare/direwolf_igate-v0.0.4...direwolf_igate-v0.0.5) (2026-08-07)


### Bug Fixes

* **direwolf_igate:** replace the paho threads with an aiomqtt asyncio chassis ([#429](https://github.com/bakerkj/hass-apps/issues/429)) ([d854a55](https://github.com/bakerkj/hass-apps/commit/d854a55d156ce3f03ca3b30d5d1e708976480851))

## [0.0.4](https://github.com/bakerkj/hass-apps/compare/direwolf_igate-v0.0.3...direwolf_igate-v0.0.4) (2026-08-07)


### Bug Fixes

* **direwolf_igate:** don't join paho on SIGTERM when disconnected ([#407](https://github.com/bakerkj/hass-apps/issues/407)) ([36450b0](https://github.com/bakerkj/hass-apps/commit/36450b04ec18203efc6de6fa699cbc93aae98bfb))
* **direwolf_igate:** don't lose SIGTERM to a blocked read on the main thread ([#417](https://github.com/bakerkj/hass-apps/issues/417)) ([fca88e4](https://github.com/bakerkj/hass-apps/commit/fca88e468fac9cef268a8e90515aaa83969f6083))

## [0.0.3](https://github.com/bakerkj/hass-apps/compare/direwolf_igate-v0.0.2...direwolf_igate-v0.0.3) (2026-07-31)


### Tests

* **direwolf_igate:** tolerate slow paho teardown in SIGTERM tests ([#389](https://github.com/bakerkj/hass-apps/issues/389)) ([8fedba3](https://github.com/bakerkj/hass-apps/commit/8fedba3e7e0fa04594409e95f687d6841d846fa9))

## [0.0.2](https://github.com/bakerkj/hass-apps/compare/direwolf_igate-v0.0.1...direwolf_igate-v0.0.2) (2026-07-31)


### Features

* **direwolf_igate:** add receive-only APRS IGate add-on ([#368](https://github.com/bakerkj/hass-apps/issues/368)) ([47c13e0](https://github.com/bakerkj/hass-apps/commit/47c13e0b9326741ead177234ac1003eb962963d9))

## Changelog
