from __future__ import annotations

import multiprocessing as mp
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any

from quic_migration_guard.authority import ConnectionAuthority
from quic_migration_guard.metrics import percentile
from quic_migration_guard.process_commit import ProcessCommitLog
from quic_migration_guard.model import (
    AckInfo,
    Datagram,
    MigrationConfirmation,
    MigrationRequest,
    PathState,
    StreamFrame,
    WindowCredit,
)
from quic_migration_guard.reassembly import BufferError, StreamReassembler
from quic_migration_guard.simulator import (
    Network,
    ServerNode,
    Simulation,
    run_concurrency_stress,
    run_episode,
    run_performance_benchmark,
    run_recovery_suite,
)

CONNECTION_ID = "test-quic-76301"


def _cross_process_worker(db_path: str, worker_index: int, key_count: int, queue: Any) -> None:
    log = ProcessCommitLog(db_path)
    committed = 0
    duplicate = 0
    worker_id = f"process-worker-{worker_index}-pid-{os.getpid()}"
    try:
        for key_index in range(key_count):
            commit_key = f"cross-process-frame-{key_index:04d}"
            for _ in range(2):
                accepted = log.commit_frame(
                    commit_key=commit_key,
                    connection_id=CONNECTION_ID,
                    stream_id=1,
                    offset=key_index * 1024,
                    worker_id=worker_id,
                    committed_at=float(key_index),
                )
                if accepted:
                    committed += 1
                else:
                    duplicate += 1
        queue.put((worker_index, committed, duplicate, log.count()))
    finally:
        log.close()


def migration_datagram(
    seq: int,
    path_id: str,
    *,
    key_generation: int | None = None,
    nonce: str | None = None,
    at: float = 0.1,
) -> tuple[MigrationRequest, Datagram]:
    key_generation = seq if key_generation is None else key_generation
    nonce = nonce or f"nonce-{seq}"
    request = MigrationRequest(
        migration_id=f"migration-{seq}",
        connection_id=CONNECTION_ID,
        from_path="path-0",
        to_path=path_id,
        authority_generation=seq,
        cid_generation=seq,
        migration_seq=seq,
        key_generation=key_generation,
        key_phase=seq & 1,
        nonce=nonce,
        requested_at=at,
    )
    datagram = Datagram(
        datagram_id=f"migration-request-{seq}",
        connection_id=CONNECTION_ID,
        kind="migration_request",
        created_at=at,
        source_path=path_id,
        authority_generation=seq,
        cid_generation=seq,
        migration_seq=seq,
        key_generation=key_generation,
        key_phase=seq & 1,
        migration=request,
    )
    return request, datagram


def confirmation_datagram(request: MigrationRequest, *, datagram_id: str | None = None) -> Datagram:
    confirmation = MigrationConfirmation(
        migration_id=request.migration_id,
        nonce=request.nonce,
        path_id=request.to_path,
        authority_generation=request.authority_generation,
        cid_generation=request.cid_generation,
        migration_seq=request.migration_seq,
        key_generation=request.key_generation,
        confirmed_at=request.requested_at + 0.02,
    )
    return Datagram(
        datagram_id=datagram_id or f"migration-confirmation-{request.migration_seq}",
        connection_id=CONNECTION_ID,
        kind="migration_confirmation",
        created_at=confirmation.confirmed_at,
        source_path=request.to_path,
        authority_generation=confirmation.authority_generation,
        cid_generation=confirmation.cid_generation,
        migration_seq=confirmation.migration_seq,
        key_generation=confirmation.key_generation,
        confirmation=confirmation,
    )


class GenerationAuthorityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.authority = ConnectionAuthority(CONNECTION_ID, now=0.0)

    def test_double_migration_has_one_authoritative_generation(self) -> None:
        first_request, first_datagram = migration_datagram(1, "path-1", at=0.10)
        first_result = self.authority.handle_datagram(
            first_datagram, now=0.10, worker_id="worker-0", server_epoch=0
        )
        self.assertTrue(first_result.accepted, first_result.reason)
        self.assertEqual(self.authority.migration_seq, 1)
        self.assertEqual(self.authority.pending_path_id, "path-1")

        second_request, second_datagram = migration_datagram(2, "path-2", at=0.12)
        second_result = self.authority.handle_datagram(
            second_datagram, now=0.12, worker_id="worker-1", server_epoch=0
        )
        self.assertTrue(second_result.accepted, second_result.reason)
        self.assertEqual(self.authority.migration_seq, 2)
        self.assertEqual(self.authority.pending_path_id, "path-2")
        self.assertEqual(self.authority.paths["path-1"].state, PathState.SUPERSEDED)

        stale_first = confirmation_datagram(first_request, datagram_id="stale-confirm-1")
        stale_result = self.authority.handle_datagram(
            stale_first, now=0.13, worker_id="worker-2", server_epoch=0
        )
        self.assertFalse(stale_result.accepted)
        self.assertEqual(stale_result.reason, "stale_migration_confirmation")
        self.assertEqual(self.authority.active_path_id, "path-0")

        valid_second = confirmation_datagram(second_request)
        valid_result = self.authority.handle_datagram(
            valid_second, now=0.14, worker_id="worker-0", server_epoch=0
        )
        self.assertTrue(valid_result.accepted, valid_result.reason)
        self.assertEqual(valid_result.reason, "migration_activated")
        self.assertEqual(self.authority.active_path_id, "path-2")
        self.assertEqual(self.authority.paths["path-0"].state, PathState.RETIRED)

        late_first_result = self.authority.handle_datagram(
            confirmation_datagram(first_request, datagram_id="late-confirm-1"),
            now=0.15,
            worker_id="worker-1",
            server_epoch=0,
        )
        self.assertFalse(late_first_result.accepted)
        self.assertEqual(late_first_result.reason, "stale_migration_confirmation")

    def test_old_path_credit_cannot_expand_new_window(self) -> None:
        _, second_datagram = migration_datagram(2, "path-2", at=0.12)
        self.authority.handle_datagram(second_datagram, now=0.12)

        stale_credit = WindowCredit(
            credit_id="old-path-credit",
            connection_id=CONNECTION_ID,
            stream_id=1,
            max_offset=99_999_999,
            authority_generation=0,
            cid_generation=0,
            migration_seq=0,
            key_generation=0,
            path_id="path-0",
            created_at=0.13,
        )
        stale_ack = AckInfo(
            ack_id="old-path-ack",
            path_id="path-0",
            authority_generation=0,
            cid_generation=0,
            migration_seq=0,
            key_generation=0,
            credit=stale_credit,
        )
        stale_datagram = Datagram(
            datagram_id="old-path-ack-dg",
            connection_id=CONNECTION_ID,
            kind="ack",
            created_at=0.13,
            source_path="path-0",
            ack=stale_ack,
        )
        result = self.authority.handle_datagram(stale_datagram, now=0.13)
        self.assertTrue(result.accepted)
        self.assertEqual(self.authority.flow.stale_credit_count, 1)
        self.assertNotIn(1, self.authority.flow.streams)

        valid_credit = WindowCredit(
            credit_id="new-path-credit",
            connection_id=CONNECTION_ID,
            stream_id=1,
            max_offset=524_288,
            authority_generation=2,
            cid_generation=2,
            migration_seq=2,
            key_generation=2,
            path_id="path-2",
            created_at=0.14,
        )
        valid_ack = AckInfo(
            ack_id="new-path-ack",
            path_id="path-2",
            authority_generation=2,
            cid_generation=2,
            migration_seq=2,
            key_generation=2,
            credit=valid_credit,
        )
        valid_datagram = Datagram(
            datagram_id="new-path-ack-dg",
            connection_id=CONNECTION_ID,
            kind="ack",
            created_at=0.14,
            source_path="path-2",
            ack=valid_ack,
        )
        self.authority.handle_datagram(valid_datagram, now=0.14)
        self.assertEqual(self.authority.flow.streams[1].granted_max_offset, 524_288)

    def test_old_ack_still_clears_old_retransmission_state(self) -> None:
        frame = StreamFrame(
            stream_id=1,
            offset=0,
            payload=b"old-stream-payload",
            frame_id=f"{CONNECTION_ID}:s1:o0",
            sequence=0,
            first_sent_at=0.0,
            authority_generation=0,
            cid_generation=0,
            migration_seq=0,
            key_generation=0,
            path_id="path-0",
        )
        self.authority.reliability.register_new(frame, now=0.0, datagram_id="frame-1")
        ack = AckInfo(
            ack_id="old-ack",
            path_id="path-0",
            authority_generation=0,
            cid_generation=0,
            migration_seq=0,
            key_generation=0,
            frame_ids=(frame.frame_id,),
        )
        datagram = Datagram(
            datagram_id="old-ack-dg",
            connection_id=CONNECTION_ID,
            kind="ack",
            created_at=0.05,
            source_path="path-0",
            ack=ack,
        )
        self.authority.handle_datagram(datagram, now=0.05)
        self.assertEqual(self.authority.reliability.frames[frame.frame_id].status, "acked")
        self.assertEqual(self.authority.reliability.outstanding_bytes(), 0)

    def test_old_worker_epoch_is_fenced_after_restart(self) -> None:
        simulation = Simulation(1)
        network = Network(simulation, chaos=False)
        server = ServerNode(simulation, CONNECTION_ID)
        server.network = network
        server.authority.start_stream(1, 4096, 1024, now=0.0)
        server.authority.produce_due(0.0, max_frames=4)

        new_epoch = server.restart_worker("worker-0", 0.20)
        self.assertEqual(new_epoch, 1)
        self.assertEqual(server.authority.worker_epochs["worker-0"], 1)
        self.assertEqual(server.authority.production_streams[1].sent_bytes, 4096)

        fenced = Datagram(
            datagram_id="old-worker-message",
            connection_id=CONNECTION_ID,
            kind="ack",
            created_at=0.21,
            source_path="path-0",
            ack=AckInfo(
                ack_id="fenced-ack",
                path_id="path-0",
                authority_generation=0,
                cid_generation=0,
                migration_seq=0,
                key_generation=0,
            ),
        )
        result = server.receive_old_worker_epoch(fenced, 0.21, "worker-0", 0)
        self.assertFalse(result.accepted)
        self.assertEqual(result.reason, "fenced_server_epoch")

        current_result = server.receive(fenced, 0.22, worker_id="worker-0", server_epoch=1)
        self.assertTrue(current_result.accepted, current_result.reason)


class ReassemblyTests(unittest.TestCase):
    def test_frames_are_delivered_contiguously_and_duplicates_absorbed(self) -> None:
        reassembler = StreamReassembler(1)
        payloads = {0: b"0000", 4: b"1111", 8: b"2222"}

        late_middle = StreamFrame(
            1, 4, payloads[4], "f-4", 1, 0.0, 0, 0, 0, 0, "path-0"
        )
        result = reassembler.accept(late_middle, now=0.01)
        self.assertEqual(result.status.value, "out_of_order")
        self.assertEqual(reassembler.next_offset, 0)

        first = StreamFrame(
            1, 0, payloads[0], "f-0", 0, 0.0, 0, 0, 0, 0, "path-0"
        )
        result = reassembler.accept(first, now=0.02)
        self.assertEqual(result.status.value, "delivered")
        self.assertEqual([frame.offset for frame in result.delivered], [0, 4])
        self.assertEqual(reassembler.next_offset, 8)

        duplicate_first = StreamFrame(
            1, 0, payloads[0], "f-0", 0, 0.0, 0, 0, 0, 0, "path-0"
        )
        result = reassembler.accept(duplicate_first, now=0.03)
        self.assertEqual(result.status.value, "duplicate_absorbed")

        last = StreamFrame(
            1, 8, payloads[8], "f-8", 2, 0.0, 0, 0, 0, 0, "path-0"
        )
        result = reassembler.accept(last, now=0.04)
        self.assertEqual(result.status.value, "delivered")
        self.assertEqual([frame.offset for frame in result.delivered], [8])
        self.assertEqual(reassembler.next_offset, 12)
        self.assertEqual(reassembler.duplicate_count, 1)
        self.assertEqual(reassembler.conflicting_replay_count, 0)

        conflicting = StreamFrame(
            1, 0, b"9999", "f-0-conflict", 3, 0.0, 0, 0, 0, 0, "path-0"
        )
        result = reassembler.accept(conflicting, now=0.05)
        self.assertEqual(result.status.value, "conflicting_replay")
        self.assertEqual(reassembler.conflicting_replay_count, 1)

    def test_buffer_limit_is_enforced(self) -> None:
        reassembler = StreamReassembler(1, max_buffer_bytes=9)
        frame = StreamFrame(
            1, 0, b"0123456789", "f-too-large", 0, 0.0, 0, 0, 0, 0, "path-0"
        )
        with self.assertRaises(BufferError):
            reassembler.accept(frame, now=0.0)


class EndToEndAcceptanceTests(unittest.TestCase):
    def test_compact_compound_episode_meets_invariants(self) -> None:
        result = run_episode(123, chaos=True, quick=True)
        report = result.report
        self.assertTrue(report["passed"], report["violations"])
        self.assertTrue(report["payload_verified"])
        self.assertEqual(report["conflicting_replays"], 0)
        self.assertLessEqual(report["recovery"]["completion_recovery_s"], 3.0)
        self.assertTrue(
            all(count == 0 for count in report["server"]["dead_path_retransmissions_after_failure"].values())
        )

    def test_recovery_suite_meets_95_percent(self) -> None:
        suite = run_recovery_suite(episodes=5, seed=123)
        self.assertTrue(suite["passed"], suite["failures"])
        self.assertGreaterEqual(suite["success_rate"], 0.95)
        self.assertLessEqual(suite["recovery_max_s"], 3.0)
        self.assertEqual(suite["aggregate"]["conflicting_replays"], 0)

    def test_performance_benchmark_gates(self) -> None:
        benchmark = run_performance_benchmark(rounds=1, seed=123, workload_bytes=65_536)
        self.assertTrue(benchmark["passed"], benchmark["rounds_detail"])
        self.assertGreaterEqual(benchmark["median_throughput_ratio"], 0.75)
        self.assertLessEqual(benchmark["median_p99_ratio"], 1.15)

    def test_concurrent_workers_commit_once(self) -> None:
        stress = run_concurrency_stress(workers=4, duplicates_per_worker=20, seed=123)
        self.assertTrue(stress["passed"], stress["errors"])
        self.assertEqual(stress["unique_application_frames"], 80)
        self.assertEqual(stress["commit_count"], 80)
        self.assertEqual(stress["delivered_frames"], 80)
        self.assertEqual(stress["conflicting_replays"], 0)

    def test_cross_process_commit_log_has_unique_keys(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            db_path = str(Path(directory) / "commits.sqlite3")
            context = mp.get_context("fork")
            queue = context.Queue()
            processes = [
                context.Process(
                    target=_cross_process_worker,
                    args=(db_path, worker_index, 100, queue),
                    name=f"cross-process-worker-{worker_index}",
                )
                for worker_index in range(4)
            ]
            for process in processes:
                process.start()
            results = [queue.get(timeout=15) for _ in processes]
            for process in processes:
                process.join(timeout=15)
                self.assertEqual(process.exitcode, 0)

            log = ProcessCommitLog(db_path)
            try:
                self.assertEqual(log.count(), 100)
                self.assertEqual(sum(result[1] for result in results), 100)
                self.assertEqual(sum(result[2] for result in results), 700)
                workers = {record["worker_id"] for record in log.records()}
                self.assertLessEqual(len(workers), 4)
            finally:
                log.close()

    def test_percentile_helper(self) -> None:
        self.assertAlmostEqual(percentile([1.0, 2.0, 3.0], 0.5), 2.0)
        self.assertEqual(percentile([], 0.99), 0.0)


if __name__ == "__main__":
    unittest.main()
