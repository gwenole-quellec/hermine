"""Regression checks for the shared configuration, command and DAV helpers."""

import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from xml.etree import ElementTree as ET

from hermine.common.configuration import MAX_JSON_BYTES, load_environment, model_directory
from hermine.common.state import StateError
from hermine.common.webdav import DAV, MAX_LIST_BYTES, WebDAVError, load_webdav_config
from hermine.models.synchronize import ModelSync
from hermine.orchestrator.jobs.commands import ExecutionError, resolve_command
from hermine.orchestrator.jobs.inbox import InvalidJob, JobInbox


CONFIG = dict(url='https://example.invalid/dav/', username='fixture',
              password='fixture', report_root='jobs')


def listing(*rows):
    root = ET.Element(DAV + 'multistatus')
    for href, collection, tag, size in rows:
        response = ET.SubElement(root, DAV + 'response')
        ET.SubElement(response, DAV + 'href').text = href
        propstat = ET.SubElement(response, DAV + 'propstat')
        ET.SubElement(propstat, DAV + 'status').text = 'HTTP/1.1 200 OK'
        prop = ET.SubElement(propstat, DAV + 'prop')
        if collection is not None:
            kind = ET.SubElement(prop, DAV + 'resourcetype')
            if collection:
                ET.SubElement(kind, DAV + 'collection')
        if tag is not None:
            ET.SubElement(prop, DAV + 'getetag').text = tag
        if size is not None:
            ET.SubElement(prop, DAV + 'getcontentlength').text = str(size)
    return ET.tostring(root, encoding='utf-8')


class SharedHelperTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.path = self.root / 'config.json'

    def write_config(self, value):
        self.path.write_bytes(value)
        self.path.chmod(0o600)

    def test_environment_configuration(self):
        self.write_config(b'{"MODELS_DIR":"/weights","WORKERS":"16"}')
        values = load_environment(self.path)
        self.assertEqual(values['WORKERS'], '16')
        self.assertEqual(model_directory(values), Path('/weights'))
        self.assertEqual(load_environment(None), {})
        for value in (b'{"X":"a","X":"b"}', b'{"X":NaN}', b'{"X":1e999}',
                      b'{"WORKERS":16}', b'{"JOB_ID":"x"}', b'{"X":"\\u0000"}',
                      b'{"lowercase":"x"}', b'[]'):
            with self.subTest(value=value):
                self.write_config(value)
                with self.assertRaises(ValueError):
                    load_environment(self.path)
        with self.assertRaises(ValueError):
            model_directory({'MODELS_DIR': 'relative'})
        with self.assertRaises(ValueError):
            model_directory({})

    def test_private_and_bounded_configuration(self):
        self.write_config(b'{}')
        self.path.chmod(0o644)
        with self.assertRaises(StateError):
            load_environment(self.path)
        self.path.chmod(0o600)
        link = self.root / 'link'
        link.symlink_to(self.path)
        with self.assertRaises(OSError):
            load_environment(link)
        self.write_config(b' ' * (MAX_JSON_BYTES + 1))
        with self.assertRaises(StateError):
            load_environment(self.path)

    def test_webdav_configuration_is_strict(self):
        self.write_config(b'{"url":"https://example.invalid/dav/","login":"fixture",'
                          b'"password":"fixture","report_root":"jobs"}')
        self.assertEqual(load_webdav_config(self.path), CONFIG)
        self.write_config(b'{"url":"https://example.invalid/dav/","login":"fixture",'
                          b'"password":"fixture","report_root":"jobs","report_root":"other"}')
        with self.assertRaises(ValueError):
            load_webdav_config(self.path)

    def test_resolved_commands_are_revalidated(self):
        command = ['python3', '-m', 'app.module', '--output', '${OUT}', '--reuse']
        self.assertEqual(resolve_command(command, {'OUT': '/data/a b'}),
                         ('python', '-u', '-m', 'app.module', '--output', '/data/a b'))
        for value in ('--plan', '--overwrite=all', '--', '', '\0'):
            with self.subTest(value=value), self.assertRaises(ExecutionError):
                resolve_command(command, {'OUT': value})
        for variables in ({}, {'OUT': '${NESTED}'}):
            with self.assertRaises(ValueError):
                resolve_command(command, variables)

    def test_model_listing_and_job_listing(self):
        sync = ModelSync(CONFIG, 'weights', self.root)
        data = listing(('/dav/weights/', True, None, None),
                       ('/dav/weights/large%20model.pt', False, '"tag"', 100),
                       ('/dav/weights/sub/', True, None, None))
        response = io.BytesIO(data)
        response.status = 207
        with patch.object(sync, 'request', return_value=response) as request:
            self.assertEqual(list(sync.list_directory(sync.base)),
                             [('large model.pt', False, 100, '"tag"'), ('sub', True, None, None)])
            self.assertEqual(request.call_args.kwargs['headers']['Depth'], '1')
            self.assertIn(b'getcontentlength', request.call_args.kwargs['data'])
        inbox = JobInbox(CONFIG)
        data = listing(('/dav/jobs/job/', True, None, None),
                       ('/dav/jobs/unknown/', None, None, None),
                       ('https://other.invalid/dav/jobs/remote/', True, None, None))
        with patch.object(inbox, '_request', return_value=data):
            self.assertEqual(inbox.list_jobs(), ['job'])

    def test_model_rejects_unsafe_or_ambiguous_listings(self):
        sync = ModelSync(CONFIG, 'weights', self.root)
        bad_rows = [
            ('https://other.invalid/dav/weights/m.pt', False, '"tag"', 1),
            ('/dav/weights/%2e%2e/m.pt', False, '"tag"', 1),
            ('/dav/weights/a%2fb.pt', False, '"tag"', 1),
            ('/dav/weights/a/b.pt', False, '"tag"', 1),
            ('/dav/weights/m.pt?x=1', False, '"tag"', 1),
            ('/dav/weights/m.pt', None, '"tag"', 1),
            ('/dav/weights/m.pt', False, '"tag"', -1),
        ]
        for data in [listing(row) for row in bad_rows] + [
            listing(('/dav/weights/m.pt', False, '"tag"', 1),
                    ('/dav/weights/m.pt', False, '"other"', 1)),
            b'<!DOCTYPE x [<!ENTITY a "entity">]><x/>',
            b'<not-multistatus/>',
        ]:
            with self.subTest(data=data):
                response = io.BytesIO(data)
                response.status = 207
                with patch.object(sync, 'request', return_value=response), self.assertRaises(WebDAVError):
                    list(sync.list_directory(sync.base))

    def test_bounded_listing_and_unexpected_http_status(self):
        sync = ModelSync(CONFIG, 'weights', self.root)
        for status, data in ((200, listing()), (207, b' ' * (MAX_LIST_BYTES + 1))):
            response = io.BytesIO(data)
            response.status = status
            with patch.object(sync, 'request', return_value=response), self.assertRaises(WebDAVError):
                list(sync.list_directory(sync.base))
        inbox = JobInbox(CONFIG)
        response = io.BytesIO(b' ' * (MAX_JSON_BYTES + 1))
        response.status = 200
        with patch.object(inbox, 'request', return_value=response), self.assertRaises(InvalidJob):
            inbox.read_json('job', 'job.json')


if __name__ == '__main__':
    unittest.main()
