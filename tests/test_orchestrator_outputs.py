"""Plan-time and frozen-plan output boundary validation."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from hermine.orchestrator.jobs.outputs import plan_outputs, planned_output, validate_unit_outputs
from test_application_fixture import fixture_runtime
from test_orchestrator_layout import FIXTURE


class OutputTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name).resolve()
        self.boundary = self.base / 'output'
        self.command = ['python', '-u', '-m', 'fixture', '--output', str(self.boundary)]

    def test_exact_nested_and_equals_output_option(self):
        for root in (self.boundary, self.boundary / 'qualification'):
            for command in (self.command, ['python', '-m', 'fixture', '--output=' + str(self.boundary)]):
                self.assertEqual(planned_output(command, {'output_root': str(root)}), root)

    def test_unit_outputs_cannot_escape_plan(self):
        root = self.boundary / 'qualification'
        for directory, name in ((root.parent, 'data.bin'), (root, '../outside'),
                                (root, str(self.base / 'outside'))):
            with self.assertRaises(ValueError):
                validate_unit_outputs(root, {'units': [{'output_dir': str(directory), 'expected_outputs': [name]}]})
        validate_unit_outputs(root, {'units': [{'output_dir': str(root), 'expected_outputs': ['data.bin']}]})

    def test_nested_sibling_plans_and_overlap(self):
        parent = self.boundary
        commands = [self.command[:4] + ['--output', str(parent / name)] for name in ('h1', 'h2')]
        frozen = dict(version=1, configuration={'tasks': [{'command': cmd} for cmd in commands]},
                      plans=[{'plan': {'output_root': str(parent / name / 'qualification')}}
                             for name in ('h1', 'h2')])
        self.assertEqual(plan_outputs(commands, frozen),
                         (parent / 'h1/qualification', parent / 'h2/qualification'))
        # Even if the declared boundaries overlap, two plans cannot select
        # overlapping effective roots.
        commands[1] = self.command
        frozen['configuration']['tasks'][1]['command'] = commands[1]
        frozen['plans'][1]['plan']['output_root'] = str(parent / 'h1/qualification')
        with self.assertRaisesRegex(ValueError, 'overlap'):
            plan_outputs(commands, frozen)

    def test_real_plan_outside_boundary_never_executes(self):
        checkout = self.base / 'repo'
        source = checkout / 'src'
        source.mkdir(parents=True)
        code = FIXTURE.replace('root = args.output.resolve()',
                               'root = args.output.resolve().parent / "outside"')
        (source / 'fixture.py').write_text(code)
        config = self.base / 'campaign.json'
        config.write_text(json.dumps(dict(name='Boundary test', max_retries=0,
                                         tasks=[dict(id='fixture', label='Fixture', command=self.command)])))
        runtime_root = self.base / 'runtime'
        fixture_runtime(self.base, runtime_root)
        result = subprocess.run([sys.executable, '-m', 'hermine.orchestrator', '_campaign',
                                 str(config), str(self.base / 'run'), str(checkout), 'src',
                                 str(runtime_root / 'runtime.json')],
                                capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        self.assertIn('Planned output is outside', result.stderr)
        self.assertFalse((self.base / 'outside').exists())
        self.assertFalse((self.base / 'run/campaign_plan.json').exists())


if __name__ == '__main__':
    unittest.main()
