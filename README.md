# FreeBandcampHeckYeah

Utility to get free music from Bandcamp.

It was made with a bunch of AI slop, and not thoroughly tested, so some free releases may be missed.

## Dependencies

Uses my [kahscrape](https://github.com/kahpaibe/kahscrape/) library for scraping and rate-limiting. This project has the same dependencies.

## Installation

Clone this repository with recursive submodules:
```bash
git clone --recursive https://github.com/kahpaibe/FreeBandcampHeckYeah.git
```

## Usage

Set the artist page urls in `main.py` and run the script. Modify the following code:
```python
urls = ( # Urls of artist pages to scrape (can add more here)
    "https://8to7.bandcamp.com/music",
)
```
Then, run the script and enjoy !
