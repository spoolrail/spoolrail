---
name: upgrading-spoolrail
description: Use when upgrading spoolrail/spoolrail or applying its breaking changes after a version bump.
---

# Upgrading Spoolrail

Record the currently installed `spoolrail/spoolrail` version before updating Composer dependencies, or recover the previous version from Git history or the user if the dependency was already bumped. While `spoolrail/spoolrail` is on `0.x`, Composer caret constraints do not cross minor versions, so minor upgrades require updating the constraint in `composer.json`.

Read `vendor/spoolrail/spoolrail/UPGRADE.md` _after_ the update resolves so you follow the target release's guide rather than the previous version's. Apply every version section strictly newer than the starting version up through the installed version, working from oldest to newest.

Update affected application code alongside any needed configuration (`config/spoolrail.php` and `.env`) or database migration changes. Review behavioral and deployment notes for runtime shifts and operational follow-ups that static analysis and tests will not catch, and surface manual steps to the user.

If `laravel/boost` is installed and its skills were not already refreshed by Composer scripts, run `php artisan boost:update` so Spoolrail's installed skills match the new package version. Verify the upgrade with the application's static analysis and test suite.
