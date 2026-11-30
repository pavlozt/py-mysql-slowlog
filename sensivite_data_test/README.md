# Manual tests for private slow log files

Large or private data should not be added to Git. Place `.log` and/or `.gz`
files in the `sensivite_data_test/data/` directory on your computer. This directory
is listed in `.gitignore`.

Install the development dependencies from the project root and run only these tests:

```bash
python -m pip install -e '.[dev]'
python -m pytest sensivite_data_test/test_file_processing.py -v
```

A regular `python -m pytest` run and the CI workflow continue to run only the tests
in `tests/`; manual tests are not part of the automated test run.
