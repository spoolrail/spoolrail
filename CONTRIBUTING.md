# Contribution Guidelines

## Pull Requests

Pull requests for bug fixes and documentation are welcome. For anything else, please start with an issue describing your use case. Unsolicited pull requests for new features will usually be closed.

## Getting Started

```bash
git clone https://github.com/spoolrail/spoolrail.git
cd spoolrail
composer install
npm install
```

## Docker

Start the repository-managed services before running tests or developing a driver:

```bash
docker compose up -d --wait
composer test
```

Stop them with:

```bash
docker compose down
```

## External Tests

Regular `composer test` runs the AWS SNS/SQS and Google Pub/Sub drivers against local emulators. External tests run them against the real services, which requires cloud credentials and may incur charges.

See the [External test guide](tests/External/README.md) for setup and usage.

## Git Hooks

Recommended for checking formatting and running static analysis before each commit:

```bash
sh install-git-hooks.sh
```

## Commands

> Mutation testing and coverage commands require Xdebug in coverage mode or enabled PCOV.

| Command                  | Purpose                                            |
| ------------------------ | -------------------------------------------------- |
| `composer test`          | Run the default suite.                             |
| `composer test:property` | Run the stateful property test suite.              |
| `composer test:external` | Run billable tests against real cloud services.    |
| `composer format`        | Run Laravel Pint and Prettier formatting.          |
| `composer format:check`  | Check Laravel Pint and Prettier formatting.        |
| `composer analyse`       | Run static analysis (`phpstan`).                   |
| `composer refactor`      | Apply Rector refactors.                            |
| `composer mutate`        | Run mutation testing across the package.           |
| `composer mutate:herd`   | Run mutation testing via Laravel Herd tooling.     |
| `composer coverage`      | Run tests with local coverage (`pest --coverage`). |
| `composer coverage:herd` | Run coverage via Laravel Herd tooling.             |

## Testing Lower Dependency Versions

To validate compatibility with Laravel 12 without editing `composer.json`:

```bash
composer update -W \
    illuminate/console:^12.0 \
    illuminate/contracts:^12.0 \
    illuminate/http:^12.0 \
    illuminate/queue:^12.0 \
    illuminate/support:^12.0 \
    orchestra/testbench:^10.0 \
    pestphp/pest:^4.0 \
    pestphp/pest-plugin-laravel:^4.0
```

Pest 5 [does not support Laravel 12](https://github.com/pestphp/pest/pull/1772). Keep tests compatible with both Pest versions until Laravel 12 support is dropped.

## Claude Code

Agent guidance should be stored in `AGENTS.md` and `.agents/skills`. Claude Code reads `AGENTS.md` natively, but skills need a symlink:

```bash
mkdir -p .claude
ln -s ../.agents/skills .claude/skills
```
