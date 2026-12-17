# Census Data Collector  
The census data collector is a geographic based tool to query census data from
the TigerWeb REST services and the US Census API. Queryable census products
 include:  
* TigerWeb
* Decenial Census data from Sf3
* ACS 1-Year
* ACS 5-Year

## Installation
_Method 1_: Download the census data collector from 
https://github.com/jlarsen-usgs/census-data-collector navigate to the package 
in either an anaconda prompt, terminal, or command prompt window and 
 run:
```shell script
pip install .
```

_Method 2_: Install directly from Github using"
```shell script
pip install https://github.com/jlarsen-usgs/census-data-collector/zipball/master
```

## Quickstart guide
The census data collector uses geographic information from shapefiles to query 
data.

__Importing census data collector__
```python
import censusdc
```

__Grabbing features from TigerWeb__  
TigerWeb hosts feature layers that are tagged with geographic id information
that can be used for creating census api data pulls. The `TigerWeb` class 
accepts polygon and point shapefiles and can query a host of 
geographic information for the census.  

*__Example 1__*:  
_Sacramento neighborhood polygons:_  
Two polygons have been drawn; one for the Tahoe Park and one for the La Riviera
 neighborhood  
<p align="center">
  <img src="https://raw.githubusercontent.com/jlarsen-usgs/census-data-collector/master/data/Sacramento_neighborhoods.png" alt="Sacto"/>
</p>

We will use this shapefile and these polygon features to query block
information for the 2010 census
```python
from pathlib import Path
import geopandas as gpd
import pandas as pd
import matplotlib.pyplot as plt

# import censusdc functionality
from censusdc import TigerWeb, Acs5, CensusApi

shp_file = Path('data/Sacramento_neighborhoods.shp')
gdf = gpd.read_file(shp_file)

# if the geodataframe has a label field for polygons we can tag data 
# using the field parameter
tigweb = TigerWeb(gdf, field="name")

# default method gets all relevant tigerweb attributes
tigweb.get_data(2010)

# returns a geodataframe of census information
features = tigweb.features
```
we can visualize the features using geopandas built in plotting methods
 ```python
import matplotlib.pyplot as plt

fig, ax = plt.subplots()
features.plot(ax=ax)
gdf.plot(ax=ax, facecolor="None", edgecolor="r")

ax.axis('scaled')
plt.show()
```
<p align="center">
  <img src="https://raw.githubusercontent.com/jlarsen-usgs/census-data-collector/master/data/Tigerweb_example.png" alt="TigerWeb"/>
</p>

__*Using tigerweb features to grab census data*__

After we get a feature set from tigerweb, we can grab data. In this example we 
are getting data from the 2013 American Community Survey 5 year data set and 
plot population of census block groups. Data from the Census data pull is 
added to each GeoJSON feature to keep spatial correlation. Here is an example:

```python
from censusdc import TigerWeb, Acs5
import geopandas as gpd
import matplotlib.pyplot as plt
from pathlib import Path
import numpy as np

# the user must have a census api key to pull data from the Acs5
with open("api_key.dat") as api:
    apikey = api.readline().strip()

shp_name = Path('data/Sacramento_neighborhoods.shp')
gdf = gpd.read_file(shp_name)

tigweb = TigerWeb(gdf, field='name')
tigweb.get_data(2013, level='tract')

# get ACS5 data
acs = Acs5(tigweb.features, 2013, apikey)
acs.get_data(retry=20)  # number of retries for connection issues
cen_feats = acs.features

fig, ax = plt.subplots()
# plot population
cen_feats.plot(column="B01003_001E", ax=ax)
# plot outlines
ax = gdf.plot(ax=ax, facecolor="None", edgecolor="k")
ax.axis('scaled')
plt.colorbar(ax.collections[0], shrink=0.4);
```
<p align="center">
  <img src="https://raw.githubusercontent.com/jlarsen-usgs/census-data-collector/master/data/Tigerweb_points_population.png" alt="Acs5_pop_2013"/>
</p>


__*Area weighting to create a single census estimate for a user provided AOI*__

Often when Census Data is collected for a research project census data must be resampled or 
aggregated to fit into an area of interest or study area boundaries. There are many methods
to do this, but for this example we use the built in area weighted approach that can be adapted
for use in more complex problems. Here is a "full-stack" example of this.

Example:
```python
from censusdc import TigerWeb, CensusApi
from censusdc.defaults import CensusDefaults
from censusdc.utils import area_weighted_resampling

import pandas as pd
import geopandas as gpd
import matplotlib.pyplot as plt
from pathlib import Path

# the user must have a census api key to pull data from the Acs5
with open("api_key.dat") as api:
    apikey = api.readline().strip()

year = 2005
shp_name = Path('data/Sacramento_neighborhoods.shp')
gdf = gpd.read_file(shp_name)

tigweb = TigerWeb(gdf, field='name')
tigweb.get_data(year, level='tract')

# grab some variables from the census defaults
defaults = CensusDefaults("acs-acs5")
dfd = defaults.dataframe
dfd = dfd[dfd.name.isin(["population", "median_income"])]
variables = dfd.cen_code.tolist()

# get ACS5 data using the general use CensusApi class
capi = CensusApi(tigweb.features, year, "acs-acs5", apikey)
capi.get_data(retry=20)  # number of retries for connection issues
cen_feats = capi.features

# rename features using information in the defaults dataframe
renames = {r["cen_code"]: r["name"] for _, r in dfd.iterrows()}
cen_feats = cen_feats.rename(columns=renames)

# perform area weighted accumulation on the population feature
pop_features = cen_feats[["geometry", "GEOID", "population"]]
dfpop_resamaple = area_weighted_resampling(pop_features, gdf, groupby="name", method="accumulate")

# perform area weighted mean resampling on median income
med_features = cen_feats[["geometry", "GEOID", "median_income"]]
dfmn_resample = area_weighted_resampling(med_features, gdf, groupby="name", method="mean")

# join the results and plot
gdfout = pd.merge(gdf, dfpop_resamaple, on="name")
gdfout = pd.merge(gdfout, dfmn_resample, on="name")
ax = gdfout.plot(column="population", cmap="viridis")
plt.colorbar(ax.collections[0], shrink=0.3)
```


__*Using Census Data Discovery tools to get information about supported census datasets*__

The `data_discovery` module queries the US Census Bureau API and returns pandas dataframes of Census API
products that `censusdc` currently supports

The `get_supported_products()` method queries the API and returns information about the vintage, datasets, and API links
to geographies and variables.

 Example:
 ```python
from censusdc import data_discovery

dfsupport = data_discovery.get_supported_products()
dfsupport.head(10)
```
<p align="center">
  <img src="https://raw.githubusercontent.com/jlarsen-usgs/census-data-collector/main/data/supported_products.png" alt="table of census products"/>
</p>


The `get_geographies()` method can be used to query which geographies exist and are supported for a given
census product and vintage (year of survey). 

Example:
```python
from censusdc import data_discovery

dfgeo = data_discovery.get_geographies("acs-acs5", 2021)
dfgeo.head(16)
```
<p align="center">
  <img src="https://raw.githubusercontent.com/jlarsen-usgs/census-data-collector/main/data/supported_geographies.png" alt="table of census geographies"/>
</p>


We can also get a listing of all of the census variables that a given census product has using the
`get_variables()` method.

Example:
```python
from censusdc import data_discovery

acs_vars = data_discovery.get_variables("acs-acs5", 2021)
acs_vars.head(20)
```
<p align="center">
  <img src="https://raw.githubusercontent.com/jlarsen-usgs/census-data-collector/main/data/census_variables.png" alt="table of census geographies"/>
</p>


## Example Jupyter Notebooks
Fully functioning example notebooks can be found [here](https://github.com/jlarsen-usgs/census-data-collector/tree/master/examples)

## Development
This project is in active development and is in the alpha stages. Suggestions
for updates and active collaboration are welcome.

## Authors
Joshua D. Larsen
Saalem Adera

## Building the documentation
The HTML documentation is built with Sphinx (furo theme) from the `.doc` folder.
The API pages are generated from the docstrings at build time, so they are not
checked in.
```shell script
pip install -r .doc/requirements.txt
cd .doc
make.bat html        # Windows
make html            # Linux / macOS
```
The output is written to `.doc/_build/html/index.html`. `make clean` removes the
build output and the generated `.doc/source` folder. The docs version is read from
`setup.py`. Hosted builds are configured in `.readthedocs.yaml` (Read the Docs)
and `.github/workflows/docs.yml` (GitHub Pages).
