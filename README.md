# Snow Buddy Alps (web) — limited release

Snow depth, new snow, snowpack and 7-day snow forecasts for Swiss (SLF), Austrian (GeoSphere) and French (Météo-France) snow stations, with today’s avalanche danger across the Alps and Pyrenees, by Buddy Climber.
This is a test version shared with a small group. Please don't post the link publicly.

## For testers

1. Open the link you were sent in **Chrome** (on a PC, Mac or Android phone).
2. To install it like an app:
   - **PC or Mac:** click the install icon at the right end of the address bar (a monitor with a down arrow), or open the ⋮ menu → *Cast, save and share* → *Install page as app*.
   - **Android:** ⋮ menu → *Add to home screen* → *Install*.
3. Pick a region at the top. *Snowpack*, *New Snow* and *Forecast* are maps; click any station for its forecast and season history. The arrow on the right edge of the map opens the station list. Turn on *Avalanche danger* on the New Snow tab.

Your favorites and settings are kept in your own browser on that device.

## Data

WSL Institute for Snow and Avalanche Research SLF (IMIS stations and observer study plots), GeoSphere Austria (CC BY 4.0), Météo-France (Licence Ouverte 2.0), Meteocat (Generalitat de Catalunya open data), Open-Meteo weather models (CC BY 4.0), EAWS avalanche warning services via avalanche.report, OpenTopoMap, swisstopo and Esri base maps.
Always read the full avalanche bulletin before going into the backcountry.

## How it works (for the maintainer)

`scripts/update-data.mjs` runs in GitHub Actions every 2 hours (`.github/workflows/update.yml`). It collects the station readings, works out the medians and the season so far, and publishes them with the site as `data/*.json`. The SLF API does not allow browsers to call it directly, which is why the data is gathered there instead of in the page.
