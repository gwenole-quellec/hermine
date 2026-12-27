"""Offline WebDAV request counts, immutable submissions and removal polling."""

import hashlib
import json
import os
import tempfile
import threading
import unittest
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.parse import unquote, urlsplit
from xml.etree import ElementTree as ET

from hermine.common.webdav import WebDAVError
from hermine.orchestrator.jobs.acquisition import CACHE, scan
from hermine.orchestrator.jobs.inbox import DAV, JobInbox, private_directory
from hermine.orchestrator.jobs.queue import JobQueue, locked_queue
from hermine.orchestrator.jobs.removal import JobRemoval
from hermine.orchestrator.service import Service
import test_orchestrator_remove as removal_fixture


class FakeDAV(JobInbox):
    """Exercise the real DAV parser and JSON acquisition without network."""
    def __init__(self):
        self.base = 'https://example.invalid/dav/jobs/'
        self.config = dict(url='https://example.invalid/dav/', report_root='jobs',
                           username='fixture', password='fixture')
        self.timeout_s = 1.
        self.jobs = {}
        self.requests = []
        self.etags = {}
        self.fail_publish = False
        self.fail_listing = False
        self.before_listing = None
        self.before_get = None
        self.extras = []

    def deposit(self, job):
        self.jobs[job] = {
            'job.json': b'{"repository":"application","git_ref":"tag","campaigns":["campaign.json"]}',
            'campaign.json': b'{"name":"Fixture","tasks":[{"id":"task"}]}',
        }

    def _request(self, method, address, **kwargs):
        relative = unquote(urlsplit(address).path.removeprefix('/dav/jobs/')).strip('/')
        self.requests.append((method, relative))
        if method == 'GET':
            job, name = relative.split('/', 1)
            if self.before_get is not None:
                self.before_get(job, name)
            data = self.jobs.get(job, {}).get(name)
            tag = (kwargs.get('headers') or {}).get('If-Match')
            if data is not None and tag is not None:
                current = self.etags.get((job, name), '"' + hashlib.sha256(data).hexdigest() + '"')
                if tag != current:
                    return None  # HTTP 412: JobInbox maps failed preconditions to incomplete.
            return data
        if method != 'PROPFIND':
            raise AssertionError(method)
        if relative and self.fail_listing:
            raise WebDAVError('listing failed')
        if self.before_listing is not None:
            self.before_listing(relative)
        root = ET.Element(DAV + 'multistatus')
        entries = [('', True, None)]
        if relative:
            for name, data in self.jobs[relative].items():
                etag = self.etags.get((relative, name), '"' + hashlib.sha256(data).hexdigest() + '"')
                entries.append((name, False, etag))
        else:
            entries += [(job, True, None) for job in self.jobs]
        for name, collection, etag in entries:
            response = ET.SubElement(root, DAV + 'response')
            href = '/dav/jobs/' + (relative + '/' if relative else '') + name
            if collection and name:
                href += '/'
            ET.SubElement(response, DAV + 'href').text = href
            propstat = ET.SubElement(response, DAV + 'propstat')
            prop = ET.SubElement(propstat, DAV + 'prop')
            kind = ET.SubElement(prop, DAV + 'resourcetype')
            if collection:
                ET.SubElement(kind, DAV + 'collection')
            if etag is not None:
                ET.SubElement(prop, DAV + 'getetag').text = etag
            ET.SubElement(propstat, DAV + 'status').text = 'HTTP/1.1 200 OK'
        for extra in self.extras:
            root.append(ET.fromstring(extra))
        return ET.tostring(root)

    def publish(self, files, **config):
        job = config['report_root'].split('/')[-1]
        for name, data, _ in files:
            self.requests.append(('PUT', job + '/' + name))
            if self.fail_publish:
                raise WebDAVError('publication failed')
            self.requests.append(('MOVE', job + '/' + name))
            self.jobs[job][name] = data

    def counts(self):
        return Counter(method for method, _ in self.requests)


class NetworkTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        old = os.umask(0o077)
        self.addCleanup(os.umask, old)
        self.root = Path(temp.name).resolve()
        self.spool, self.queue = self.root / 'inbox', self.root / 'queue'
        for path in (self.spool, self.queue):
            private_directory(path)
        self.dav = FakeDAV()
        self.enterContext(patch('hermine.orchestrator.jobs.inbox.publish_files', self.dav.publish))
        self.enterContext(patch('hermine.orchestrator.jobs.removal.publish_files', self.dav.publish))

    def cycle(self, *, removal=None):
        jobs = self.dav.list_jobs()
        listings = {}
        counts = scan(self.dav, self.spool, job_ids=jobs,
                      rows=JobQueue(self.queue).rows, listings=listings)
        if removal is not None and not any(counts[k] for k in ('incomplete', 'rejected', 'errors')):
            removal.poll(self.dav, jobs, JobQueue(self.queue).rows, threading.Lock(),
                         listings=listings)
        return counts, listings

    def finish(self, job):
        with locked_queue(self.queue) as q:
            q.admit(self.spool)
            self.assertEqual(q.claim(self.spool)['job_id'], job)
            q.transition(job, 'rejected', expected='preparing')

    def test_acquisition_once_and_steady_state_counts(self):
        for i in range(10):
            self.dav.deposit(f'job{i:02d}')
        counts, _ = self.cycle()
        self.assertEqual(counts['received'], 10)
        self.assertEqual(self.dav.counts(), Counter(PROPFIND=21, GET=40, PUT=10, MOVE=10))
        for i in range(10):
            self.finish(f'job{i:02d}')
        removal = JobRemoval(self.root, {}, [])
        self.dav.requests.clear()
        counts, listings = self.cycle(removal=removal)
        self.assertEqual(counts['unchanged'], 10)
        self.assertEqual(len(listings), 10)
        self.assertEqual(self.dav.counts(), Counter(PROPFIND=11))
        # Fresh remover/service state, same durable local acquisition cache.
        self.dav.requests.clear()
        self.cycle(removal=JobRemoval(self.root, {}, []))
        self.assertEqual(self.dav.counts(), Counter(PROPFIND=11))

    def test_changed_submission_rejected_without_overwriting_local(self):
        self.dav.deposit('job')
        self.cycle()
        before = (self.spool / 'job/campaign.json').read_bytes()
        self.dav.jobs['job']['campaign.json'] = b'{"name":"Changed","tasks":[{"id":"other"}]}'
        self.dav.requests.clear()
        counts, listings = self.cycle()
        self.assertEqual(counts['rejected'], 1)
        self.assertNotIn('job', listings)
        self.assertEqual((self.spool / 'job/campaign.json').read_bytes(), before)
        self.assertEqual(self.dav.counts(), Counter(PROPFIND=3, GET=4))

    def test_report_updates_do_not_trigger_submission_download(self):
        self.dav.deposit('job')
        self.cycle()
        self.dav.jobs['job']['progress.json'] = b'{"progress":50}'
        self.dav.jobs['job']['status.json'] = b'{"status":"running"}'
        self.dav.requests.clear()
        self.cycle()
        self.assertEqual(self.dav.counts(), Counter(PROPFIND=2))

    def test_missing_receipt_and_failed_receipt_are_retried_without_download(self):
        self.dav.deposit('job')
        self.dav.fail_publish = True
        counts, _ = self.cycle()
        self.assertEqual(counts['errors'], 1)
        self.dav.fail_publish = False
        self.dav.requests.clear()
        self.cycle()
        self.assertEqual(self.dav.counts(), Counter(PROPFIND=2, PUT=1, MOVE=1))
        del self.dav.jobs['job']['receipt.json']
        self.dav.requests.clear()
        self.cycle()
        self.assertEqual(self.dav.counts(), Counter(PROPFIND=2, PUT=1, MOVE=1))

    def test_missing_and_restored_folder_revalidated(self):
        self.dav.deposit('job')
        self.cycle()
        saved = self.dav.jobs.pop('job')
        self.cycle()
        self.assertFalse((self.spool / 'job' / CACHE).exists())
        self.dav.jobs['job'] = saved
        self.dav.requests.clear()
        self.cycle()
        self.assertEqual(self.dav.counts(), Counter(PROPFIND=3, GET=4, PUT=1, MOVE=1))

    def test_weak_or_missing_etags_fall_back_to_double_read(self):
        for tag in (None, 'W/"weak"'):
            with self.subTest(tag=tag):
                self.dav.deposit('job')
                self.dav.etags['job', 'campaign.json'] = tag
                self.cycle()
                self.dav.requests.clear()
                self.cycle()
                self.assertEqual(self.dav.counts(), Counter(PROPFIND=2, GET=4))

    def test_listing_changes_during_acquisition_are_deferred(self):
        self.dav.deposit('job')
        n = 0

        def change_on_second_listing(job):
            nonlocal n
            if job == 'job':
                n += 1
                if n == 2:
                    self.dav.jobs[job]['campaign.json'] = b'{"name":"Changed","tasks":[{}]}'

        self.dav.before_listing = change_on_second_listing
        counts, listings = self.cycle()
        self.assertEqual(counts['incomplete'], 1)
        self.assertFalse(listings)
        self.assertFalse((self.spool / 'job').exists())

    def test_changed_etag_between_listing_and_get_is_deferred(self):
        self.dav.deposit('job')
        def change(job, name):
            if name == 'campaign.json':
                self.dav.jobs[job][name] = b'{"name":"Changed","tasks":[{}]}'
        self.dav.before_get = change
        counts, listings = self.cycle()
        self.assertEqual(counts['incomplete'], 1)
        self.assertFalse(listings)
        self.assertFalse((self.spool / 'job').exists())

    def test_cache_never_masks_local_corruption(self):
        self.dav.deposit('job')
        self.cycle()
        (self.spool / 'job/campaign.json').write_bytes(b'{}')
        self.dav.requests.clear()
        counts, listings = self.cycle()
        self.assertEqual(counts['errors'], 1)
        self.assertFalse(listings)

    def test_removed_job_never_listed_or_read_individually(self):
        self.dav.deposit('job')
        self.cycle()
        self.finish('job')
        with locked_queue(self.queue) as q:
            q.mark_removed('job', 'a' * 32)
            q.mark_removal_reported('job', 'a' * 32)
        self.dav.requests.clear()
        self.cycle(removal=JobRemoval(self.root, {}, []))
        self.assertEqual(self.dav.requests, [('PROPFIND', '')])

    def test_failed_listing_blocks_removal(self):
        self.dav.deposit('job')
        self.cycle()
        self.finish('job')
        self.dav.fail_listing = True
        removal = Mock()
        counts, listings = self.cycle(removal=removal)
        self.assertEqual(counts['errors'], 1)
        self.assertFalse(listings)
        removal.poll.assert_not_called()

    def test_service_publishes_only_verified_folders(self):
        self.dav.deposit('job')
        service = Service.__new__(Service)
        service.args = SimpleNamespace(timeout_s=1.)
        service.config = self.dav.config
        service.spool, service.queue = self.spool, self.queue
        service.remote_jobs = {}
        service.admission_needed = threading.Event()
        service.removal_lock = threading.Lock()
        service.removal = Mock()
        service.publish_diagnostics = Mock()
        with patch('hermine.orchestrator.service.JobInbox', return_value=self.dav):
            service.scan_once()
            self.assertIn('job', service.remote_jobs)
            service.removal.poll.assert_called_once()
            service.removal.poll.reset_mock()
            self.dav.jobs['job']['campaign.json'] = b'{"name":"Changed","tasks":[{}]}'
            service.scan_once()
            self.assertNotIn('job', service.remote_jobs)
            service.removal.poll.assert_not_called()

    def test_full_two_phase_removal_with_acquisition_cache(self):
        f = removal_fixture.RemovalTests('test_two_phase_and_permanent_tombstone')
        f.setUp()
        self.addCleanup(f.doCleanups)
        self.root, self.spool, self.queue = f.state, f.spool, f.queue
        self.dav.jobs['old'] = {name: (f.spool / 'old' / name).read_bytes()
                                for name in ('job.json', 'campaign.json')}
        self.dav.jobs['old']['remove-request.json'] = b'{}'
        self.cycle(removal=f.removal)
        report = json.loads(self.dav.jobs['old']['remove-report.json'])
        self.assertEqual(report['status'], 'ready')
        self.assertTrue(f.output.exists())
        self.dav.jobs['old']['remove.json'] = json.dumps(
            {'confirmation_id': report['confirmation_id']}).encode()
        self.cycle(removal=f.removal)
        self.assertEqual(json.loads(self.dav.jobs['old']['remove-report.json'])['status'], 'removed')
        self.assertFalse(f.root.exists())
        self.assertIn('removal_reported_at', JobQueue(self.queue).rows['old'])
        self.dav.requests.clear()
        self.cycle(removal=f.removal)
        self.assertEqual(self.dav.requests, [('PROPFIND', '')])

    def test_removal_poll_uses_listing_and_deduplicates_reports(self):
        self.dav.deposit('job')
        self.cycle()
        self.finish('job')
        removal = JobRemoval(self.root, {}, [])
        report = dict(status='ready', confirmation_id='b' * 32)
        with patch.object(removal, 'process', return_value=report) as process:
            self.dav.jobs['job']['remove-request.json'] = b'{}'
            self.dav.requests.clear()
            self.cycle(removal=removal)
            self.assertEqual(self.dav.counts(), Counter(PROPFIND=2, GET=1, PUT=1, MOVE=1))
            self.assertEqual(process.call_args.args, ('job', None))
            self.dav.requests.clear()
            self.cycle(removal=removal)
            self.assertEqual(self.dav.counts(), Counter(PROPFIND=2, GET=1))
            # A missing report is republished, even if its contents did not change.
            del self.dav.jobs['job']['remove-report.json']
            self.dav.requests.clear()
            self.cycle(removal=removal)
            self.assertEqual(self.dav.counts(), Counter(PROPFIND=2, GET=1, PUT=1, MOVE=1))
            self.dav.jobs['job']['remove.json'] = b'{"confirmation_id":"' + b'b' * 32 + b'"}'
            self.dav.requests.clear()
            self.cycle(removal=removal)
            self.assertEqual(self.dav.counts(), Counter(PROPFIND=2, GET=2))
            self.assertEqual(process.call_args.args, ('job', 'b' * 32))


if __name__ == '__main__':
    unittest.main()
