# Contributing

Thanks for considering a contribution.

## Development

Use Python 3.11 or newer. The runtime has no third-party dependencies.

~~~powershell
python -m pip install -e .
python -m pip install ruff
ruff check src tests
ruff format --check src tests
python -m unittest discover -s tests -v
~~~

Include a deterministic fixture and expected behavior for changes to event-time, watermark, lateness, or recovery semantics. Keep production claims within the documented single-process scope.

## Pull requests

- Explain the behavior change and its tradeoffs.
- Include or update focused tests.
- Keep CI green.
- Update the README when data contracts, outputs, or limitations change.
