# Contributing

## Setup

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

See the [External test guide](tests/External/README.md) for account setup, configuration, execution, and cleanup.

## Git Hooks

Install project hooks:

```bash
sh install-git-hooks.sh
```

The `pre-commit` hook runs `composer format:check` and `composer analyse`.

If you use Fork and hooks misbehave, see [this issue](https://github.com/fork-dev/Tracker/issues/996).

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

The Pest 5 upgrade is deferred until after Laravel 12 support is dropped due to [pestphp/pest#1772](https://github.com/pestphp/pest/pull/1772).

## Claude Setup (Optional)

Agent guidance should be stored in `AGENTS.md` and `.agents/skills`. Claude Code reads `AGENTS.md` natively, and expose skills with a symlink:

```bash
mkdir -p .claude
ln -s ../.agents/skills .claude/skills
```

## Editor Setup (Optional)

### Zed

Zed automatically loads the shared settings from `.zed/settings.json`, whether the repository is opened directly or as part of a parent workspace.

Suggested extensions:

- [EditorConfig](https://zed.dev/extensions/editorconfig)
- [PHP](https://zed.dev/extensions/php)
- [Laravel](https://zed.dev/extensions/laravel-official)

The shared settings don't choose a PHP language server, so configure whichever you like in Zed user settings. [PHPantom](https://zed.dev/docs/languages/php#phpantom) is a good option.

### VSCode

When the repo is opened directly, VSCode and Cursor automatically load the shared configuration from `.vscode/` and suggest the recommended extensions for installation. However, they do not discover this configuration when the project is opened as part of a larger monorepo. In that case, the parent workspace must provide its own editor configuration.

For PHP language support, install whichever extension you like. [PHPantom](https://marketplace.visualstudio.com/items?itemName=phpantom.phpantom) is a good option.

### PhpStorm

Recommended setup for consistent formatting:

- `Settings | Editor | Code Style`: ensure "Enable EditorConfig support" is checked.
- `Settings | PHP | Quality Tools | Laravel Pint`: set "Path to pint.json" to `pint.json` and select "defined in pint.json" as the ruleset
- `Settings | PHP | Quality Tools`: set Laravel Pint as external formatter
- `Settings | Tools | Actions on Save`: enable reformat on save
- `Settings | Languages & Frameworks | JavaScript | Prettier`: use automatic config, enable "Run on save", and prefer Prettier config. Include `md` in Prettier file extensions.

When opened from a parent monorepo, configure Laravel Pint to use this repository's `vendor/bin/pint` and `pint.json`. PhpStorm applies these settings project-wide, so sibling PHP projects cannot use different Pint rules.
