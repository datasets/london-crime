<a className="gh-badge" href="https://datahub.io/core/london-crime"><img src="https://badgen.net/badge/icon/View%20on%20datahub.io/orange?icon=https://datahub.io/datahub-cube-badge-icon.svg&label&scale=1.25" alt="badge" /></a>

London's recorded crime rate fell by about 40% in 16 years, from about 140 offences per 1,000 people in 1999-00 to 85 in 2015-16. Recorded offences and rates per 1,000 residents for each London borough, inner and outer London and the Metropolitan Police area, by financial year, from the London Datastore.

This dataset was scraped from the [London Datastore](https://data.london.gov.uk/).

This is a fixed copy that ends with 2016-17 and is no longer updated: the London Datastore refuses automated downloads of the file. **Leave 2016-17 out of comparisons**: its figures are a tenth to a fifth lower than the year before in every borough, which suggests a part year. The City of London is not included, as it has its own police force.

Each year is written as 31 December of its first half: 1999-12-31 is the financial year 1999-00.

Numbers of recorded offences, and rates of offences per thousand population, by broad crime grouping, by financial year and borough.
      
Rate is given as per thousand population, and are calculated using mid-year population from the first part of the financial year eg For Financial year 2008-09, mid-year estimates for 2008 are used.

Offences: These are confirmed reports of crimes being committed. All data relates to "notifiable offences" - which are designated categories of crimes that all police forces in England and Wales are required to report to the Home Office Crime rates are not available for Heathrow due to no population figures

There were changes to the police recorded crime classifications from April 2012. Therefore caution should be used when comparing sub-groups of crime figures from 2012/13 with earlier years.

Action Fraud have taken over the recording of fraud offences on behalf of individual police forces. This process began in April 2011 and was rolled out to all police forces by March 2013. Due to this change caution should be applied when comparing data over this transitional period and with earlier years.

## Data
Dataset used for this scraping have been found on [Recorderd crime: Borugh Rates](https://data.london.gov.uk/dataset/recorded_crime_rates).
 
Output data is located in `data` directory, it consists of two `csv` files:
* `crime-rates.csv`
* `recorded-offences.csv`

## Preparation
You will need Python 3.6 or greater and dataflows library to run the script

To update the data run the process script locally:

```
# Install dataflows
pip install dataflows

# Run the script
python london-crime.py
```

### License

Open Government Licence

> You are encouraged to use and re-use the Information that is available under this licence freely and flexibly, with only a few conditions.
Using Information under this licence
>Use of copyright and database right material expressly made available under this licence (the 'Information') indicates your acceptance of the terms and conditions below.
> The Licensor grants you a worldwide, royalty-free, perpetual, non-exclusive licence to use the Information subject to the conditions below.
> This licence does not affect your freedom under fair dealing or fair use or any other copyright or database right exceptions and limitations.

You may find further information [here](http://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/)

