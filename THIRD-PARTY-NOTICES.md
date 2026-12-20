# Third-party notices

M3U Stream Manager itself is one Python file and one HTML file. It uses, and
its image contains, the parts below, each under its own licence.

## In the dashboard

**Host Grotesk** typeface (a Latin subset, built into dashboard.html).
Copyright 2023 The Host Grotesk Project Authors
(https://github.com/Element-Type/HostGrotesk). SIL Open Font License 1.1; the
full text is in [licenses/OFL-HostGrotesk.txt](licenses/OFL-HostGrotesk.txt).

## Made for this project

The default outage videos (videos/) and the app icon (assets/) were made for
this project and are under its MIT licence. The text in the videos is set in
**Roboto** (Copyright 2011 Google Inc.), Apache License 2.0
(https://www.apache.org/licenses/LICENSE-2.0); the font itself is not shipped.

## Python packages (installed in the image from PyPI)

| Package | Licence |
|---|---|
| aiohttp | Apache-2.0 AND MIT |
| aiosignal, frozenlist, multidict, propcache, yarl | Apache-2.0 |
| aiohappyeyeballs | PSF-2.0 |
| attrs | MIT |
| idna | BSD-3-Clause |
| typing-extensions | PSF-2.0 |

Exact versions are pinned in requirements.txt. Each package's licence text is
in its `.dist-info` folder inside the image.

## In the image

The image is built on the official `python:3.12-slim-trixie` image (Debian 13)
and adds Debian's `ffmpeg` and `tzdata` packages. Debian packages keep their
own licences; each one's copyright file is in the image at
`/usr/share/doc/<package>/copyright`.

**FFmpeg** is used as a separate program to convert uploaded outage videos
and to read the format of a stream. Debian's ffmpeg build is licensed under
the GNU General Public License version 2 or later. Its source is available
from Debian (https://packages.debian.org/source/trixie/ffmpeg) and from
https://ffmpeg.org. This project does not modify it.

**Python** is under the Python Software Foundation License.
