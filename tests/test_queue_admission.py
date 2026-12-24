# Copyright (C) 2026 Sugar Labs
#
# SPDX-License-Identifier: GPL-3.0-or-later

import unittest

from service.queue import AODJobQueue


class TestQueueAdmission(unittest.TestCase):

    def test_failed_preparation_returns_reserved_slot(self):
        ran = []
        queue = AODJobQueue(ran.append, max_queued=1)
        self.addCleanup(queue.shutdown)

        def prepare():
            with self.assertRaisesRegex(RuntimeError, 'queue is full'):
                queue.submit('nested')
            raise ValueError('Preparation failed')

        with self.assertRaisesRegex(ValueError, 'Preparation failed'):
            queue.submit('failed', prepare=prepare)
        queue.submit('retry')
        queue.join()
        self.assertEqual(['retry'], ran)

    def test_unbounded_queue_allows_submission_during_preparation(self):
        ran = []
        queue = AODJobQueue(ran.append, max_queued=0)
        self.addCleanup(queue.shutdown)

        queue.submit('outer', prepare=lambda: queue.submit('nested'))
        queue.join()
        self.assertEqual(['nested', 'outer'], ran)
