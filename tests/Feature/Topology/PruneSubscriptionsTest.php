<?php

declare(strict_types=1);

use Illuminate\Console\Command;
use Illuminate\Support\Facades\Artisan;
use Spoolrail\Spoolrail\Contracts\CanManageTopology;
use Spoolrail\Spoolrail\Topology\PlanSubscriptionPruning;
use Spoolrail\Spoolrail\Topology\SubscriptionPruningPlan;
use Symfony\Component\Console\Output\BufferedOutput;

test('rejects blank option values', function (array $parameters, string $message): void {
    $exitCode = $this->artisan('spoolrail:prune-subscriptions', $parameters)
        ->expectsOutputToContain($message)
        ->run();

    expect($exitCode)->toBe(Command::FAILURE);
})->with([
    'connection' => [
        ['--connection' => ' '],
        'The --connection option must name a Spoolrail connection.',
    ],
    'retired prefix' => [
        ['--retired-prefix' => ' '],
        'The --retired-prefix option must name a former ownership prefix.',
    ],
]);

test('rejects a connection without package-managed topology', function (): void {
    $exitCode = $this->artisan('spoolrail:prune-subscriptions', [
        '--connection' => 'array',
    ])
        ->expectsOutputToContain('Spoolrail connection [array] does not provide package-managed topology.')
        ->run();

    expect($exitCode)->toBe(Command::FAILURE);
});

test('succeeds without confirmation or missing-declarations warning when the pruning plan is empty', function (): void {
    // --- Arrange ---
    $topology = Mockery::mock(CanManageTopology::class);
    $topology->shouldNotReceive('deleteSubscription');

    $planner = Mockery::mock(PlanSubscriptionPruning::class);
    $planner->expects('__invoke')
        ->once()
        ->with('managed', null)
        ->andReturn(new SubscriptionPruningPlan(
            $topology,
            'current-app',
            [],
            hasDeclaredSubscriptions: false,
            hasProtectedSubscriptions: false,
        ));
    app()->instance(PlanSubscriptionPruning::class, $planner);
    $output = new BufferedOutput;

    // --- Act ---
    $exitCode = Artisan::call('spoolrail:prune-subscriptions', [
        '--connection' => 'managed',
    ], $output);

    // --- Assert ---
    $rendered = $output->fetch();

    expect($exitCode)->toBe(Command::SUCCESS);
    expect($rendered)->toContain('No undeclared subscription resources were found.');
    expect($rendered)->not->toContain('No declared subscriptions protect connection');
    expect($rendered)->not->toContain('has no declared subscriptions');
});

test('warns before deleting every owned subscription when no declared subscriptions protect the connection', function (): void {
    // --- Arrange ---
    $topology = Mockery::mock(CanManageTopology::class);
    $topology->expects('deleteSubscription')->once()->with('current-app--old-orders');

    $planner = Mockery::mock(PlanSubscriptionPruning::class);
    $planner->expects('__invoke')
        ->once()
        ->with('managed', null)
        ->andReturn(new SubscriptionPruningPlan(
            $topology,
            'current-app',
            ['current-app--old-orders'],
            hasDeclaredSubscriptions: false,
            hasProtectedSubscriptions: false,
        ));
    app()->instance(PlanSubscriptionPruning::class, $planner);

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:prune-subscriptions', [
        '--connection' => 'managed',
    ])
        ->expectsOutputToContain(
            'No declared subscriptions protect connection [managed]. Pruning will delete every application-owned subscription resource found on it.',
        )
        ->expectsOutputToContain(
            'Pruning will permanently delete 1 subscription resource and discard any messages waiting for delivery.',
        )
        ->expectsOutputToContain('[current-app--old-orders]')
        ->expectsConfirmation('Delete the displayed subscription resources?', 'yes')
        ->expectsOutputToContain('Deleted subscription resource [current-app--old-orders].')
        ->run();

    // --- Assert ---
    expect($exitCode)->toBe(Command::SUCCESS);
});

test('prints the unprotected warning above the deletion plan when forced with no protected subscriptions', function (): void {
    // --- Arrange ---
    $topology = Mockery::mock(CanManageTopology::class);
    $topology->expects('deleteSubscription')->once()->with('current-app--old-orders');

    $planner = Mockery::mock(PlanSubscriptionPruning::class);
    $planner->expects('__invoke')
        ->once()
        ->with('managed', null)
        ->andReturn(new SubscriptionPruningPlan(
            $topology,
            'current-app',
            ['current-app--old-orders'],
            hasDeclaredSubscriptions: false,
            hasProtectedSubscriptions: false,
        ));
    app()->instance(PlanSubscriptionPruning::class, $planner);
    $output = new BufferedOutput;

    // --- Act ---
    $exitCode = Artisan::call('spoolrail:prune-subscriptions', [
        '--connection' => 'managed',
        '--force' => true,
    ], $output);

    // --- Assert ---
    $rendered = $output->fetch();
    $unprotectedWarning = 'No declared subscriptions protect connection [managed]. Pruning will delete every application-owned subscription resource found on it.';
    $deletionSummary = 'Pruning will permanently delete 1 subscription resource and discard any messages waiting for delivery.';

    expect($exitCode)->toBe(Command::SUCCESS);
    expect($rendered)->toContain($unprotectedWarning);
    expect($rendered)->toContain($deletionSummary);
    expect(strpos($rendered, $unprotectedWarning))->toBeLessThan(strpos($rendered, $deletionSummary));
    expect($rendered)->toContain('[current-app--old-orders]');
    expect($rendered)->toContain('Deleted subscription resource [current-app--old-orders].');
});

test('warns before interactive confirmation when the connection has no declared subscriptions while sibling same-driver subscriptions remain protected', function (): void {
    // --- Arrange ---
    $topology = Mockery::mock(CanManageTopology::class);
    $topology->expects('deleteSubscription')->once()->with('current-app--old-fifo.fifo');

    $planner = Mockery::mock(PlanSubscriptionPruning::class);
    $planner->expects('__invoke')
        ->once()
        ->with('snssqs', null)
        ->andReturn(new SubscriptionPruningPlan(
            $topology,
            'current-app',
            ['current-app--old-fifo.fifo'],
            hasDeclaredSubscriptions: false,
            hasProtectedSubscriptions: true,
        ));
    app()->instance(PlanSubscriptionPruning::class, $planner);

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:prune-subscriptions', [
        '--connection' => 'snssqs',
    ])
        ->expectsOutputToContain(
            'Connection [snssqs] has no declared subscriptions. Declared subscriptions on sibling connections using the same driver remain protected.',
        )
        ->expectsOutputToContain(
            'Pruning will permanently delete 1 subscription resource and discard any messages waiting for delivery.',
        )
        ->expectsConfirmation('Delete the displayed subscription resources?', 'yes')
        ->expectsOutputToContain('Deleted subscription resource [current-app--old-fifo.fifo].')
        ->run();

    // --- Assert ---
    expect($exitCode)->toBe(Command::SUCCESS);
});

test('warns when the connection has no declared subscriptions while sibling same-driver subscriptions remain protected', function (): void {
    // --- Arrange ---
    $topology = Mockery::mock(CanManageTopology::class);
    $topology->expects('deleteSubscription')->once()->with('current-app--old-fifo.fifo');

    $planner = Mockery::mock(PlanSubscriptionPruning::class);
    $planner->expects('__invoke')
        ->once()
        ->with('snssqs', null)
        ->andReturn(new SubscriptionPruningPlan(
            $topology,
            'current-app',
            ['current-app--old-fifo.fifo'],
            hasDeclaredSubscriptions: false,
            hasProtectedSubscriptions: true,
        ));
    app()->instance(PlanSubscriptionPruning::class, $planner);
    $output = new BufferedOutput;

    // --- Act ---
    $exitCode = Artisan::call('spoolrail:prune-subscriptions', [
        '--connection' => 'snssqs',
        '--force' => true,
    ], $output);

    // --- Assert ---
    $rendered = $output->fetch();
    $connectionWarning = 'Connection [snssqs] has no declared subscriptions. Declared subscriptions on sibling connections using the same driver remain protected.';
    $deletionSummary = 'Pruning will permanently delete 1 subscription resource and discard any messages waiting for delivery.';

    expect($exitCode)->toBe(Command::SUCCESS);
    expect($rendered)->toContain($connectionWarning);
    expect($rendered)->not->toContain('delete every application-owned subscription resource');
    expect($rendered)->toContain($deletionSummary);
    expect(strpos($rendered, $connectionWarning))->toBeLessThan(strpos($rendered, $deletionSummary));
    expect($rendered)->toContain('Deleted subscription resource [current-app--old-fifo.fifo].');
});

test('does not print a missing-declarations warning when pruning a retired prefix', function (): void {
    // --- Arrange ---
    $topology = Mockery::mock(CanManageTopology::class);
    $topology->expects('deleteSubscription')->once()->with('legacy--old-orders');

    $planner = Mockery::mock(PlanSubscriptionPruning::class);
    $planner->expects('__invoke')
        ->once()
        ->with('managed', 'legacy')
        ->andReturn(new SubscriptionPruningPlan(
            $topology,
            'legacy',
            ['legacy--old-orders'],
            hasDeclaredSubscriptions: false,
            hasProtectedSubscriptions: false,
        ));
    app()->instance(PlanSubscriptionPruning::class, $planner);
    $output = new BufferedOutput;

    // --- Act ---
    $exitCode = Artisan::call('spoolrail:prune-subscriptions', [
        '--connection' => 'managed',
        '--retired-prefix' => 'legacy',
        '--force' => true,
    ], $output);

    // --- Assert ---
    $rendered = $output->fetch();

    expect($exitCode)->toBe(Command::SUCCESS);
    expect($rendered)->not->toContain('No declared subscriptions protect connection');
    expect($rendered)->not->toContain('has no declared subscriptions');
    expect($rendered)->toContain('Deleted subscription resource [legacy--old-orders].');
});

test('shows the pruning plan and leaves it untouched when confirmation is declined', function (): void {
    // --- Arrange ---
    $topology = Mockery::mock(CanManageTopology::class);
    $topology->shouldNotReceive('deleteSubscription');

    $planner = Mockery::mock(PlanSubscriptionPruning::class);
    $planner->expects('__invoke')
        ->once()
        ->with('managed', null)
        ->andReturn(new SubscriptionPruningPlan(
            $topology,
            'planned-prefix',
            ['current-old-orders', 'current-old-invoices'],
        ));
    app()->instance(PlanSubscriptionPruning::class, $planner);

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:prune-subscriptions', [
        '--connection' => 'managed',
    ])
        ->expectsOutputToContain(
            'Inspecting connection [managed] with ownership prefix [planned-prefix].',
        )
        ->expectsOutputToContain(
            'Pruning will permanently delete 2 subscription resources and discard any messages waiting for delivery.',
        )
        ->expectsOutputToContain('[current-old-orders]')
        ->expectsConfirmation('Delete the displayed subscription resources?', 'no')
        ->expectsOutputToContain('Subscription pruning cancelled. Use [--force] to skip confirmation.')
        ->run();

    // --- Assert ---
    expect($exitCode)->toBe(Command::FAILURE);
});

test('deletes the displayed pruning plan after confirmation', function (): void {
    // --- Arrange ---
    $topology = Mockery::mock(CanManageTopology::class);
    $topology->expects('deleteSubscription')->once()->with('current-old-orders');

    $planner = Mockery::mock(PlanSubscriptionPruning::class);
    $planner->expects('__invoke')
        ->once()
        ->with('managed', null)
        ->andReturn(new SubscriptionPruningPlan(
            $topology,
            'current-app',
            ['current-old-orders'],
        ));
    app()->instance(PlanSubscriptionPruning::class, $planner);

    // --- Act ---
    $exitCode = $this->artisan('spoolrail:prune-subscriptions', [
        '--connection' => 'managed',
    ])
        ->expectsConfirmation('Delete the displayed subscription resources?', 'yes')
        ->expectsOutputToContain('Deleted subscription resource [current-old-orders].')
        ->run();

    // --- Assert ---
    expect($exitCode)->toBe(Command::SUCCESS);
});

test('deletes the displayed pruning plan without confirmation when forced', function (): void {
    // --- Arrange ---
    $topology = Mockery::mock(CanManageTopology::class);
    $topology->expects('deleteSubscription')->once()->with('current-old-orders');
    $topology->expects('deleteSubscription')->once()->with('current-old-invoices');

    $planner = Mockery::mock(PlanSubscriptionPruning::class);
    $planner->expects('__invoke')
        ->once()
        ->with('managed', null)
        ->andReturn(new SubscriptionPruningPlan(
            $topology,
            'current-app',
            ['current-old-orders', 'current-old-invoices'],
        ));
    app()->instance(PlanSubscriptionPruning::class, $planner);
    $output = new BufferedOutput;

    // --- Act ---
    $exitCode = Artisan::call('spoolrail:prune-subscriptions', [
        '--connection' => 'managed',
        '--force' => true,
    ], $output);

    // --- Assert ---
    expect($exitCode)->toBe(Command::SUCCESS);
    expect($output->fetch())
        ->toContain('Pruning will permanently delete 2 subscription resources and discard any messages waiting for delivery.')
        ->toContain('[current-old-orders]')
        ->toContain('[current-old-invoices]')
        ->toContain('Deleted subscription resource [current-old-orders].')
        ->toContain('Deleted subscription resource [current-old-invoices].');
});
