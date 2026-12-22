Note: these files have been copied from https://github.com/manzt/zarrita.js/tree/4acc746/fixtures


```sh
cd inst/extdata/fixtures
conda env create -f environment.yml
conda activate pizzarr-fixtures

cd v2
python ./generate-v2.py
```
## Icechunk

`icechunk/icechunk.zip` holds the Icechunk repositories used by
`tests/testthat/test-icechunk.R`. They are written by
`icechunk/generate-icechunk.py`, which needs Python >= 3.12 with
icechunk >= 2.3, zarr >= 3.1 and numpy. These are newer than the
`pizzarr-fixtures` environment above, so use a separate environment:

```sh
python -m venv .venv-icechunk
.venv-icechunk/bin/pip install "icechunk>=2.3" "zarr>=3.1" numpy
.venv-icechunk/bin/python inst/extdata/fixtures/icechunk/generate-icechunk.py
```

Snapshot ids are random, so every run rewrites `icechunk.zip` and its
`refs.json`.
