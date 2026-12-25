package store

import (
	"context"
	"os"
	"os/exec"
	"testing"
)

func TestCancelledUIReceiptAtomicallyRetiresProgress(t *testing.T) {
	for _, fail := range []bool{false, true} {
		name := "committed"
		if fail {
			name = "rolled back"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			s := openTestStore(t, dir)
			requireStoreOK(t, s.Accept(10, []byte(`{}`)))
			requireStoreOK(t, s.Submit(10, 42))
			requireStoreOK(t, s.SetProgressMessage(10, 7, 77))
			if fail {
				_, err := s.DB.Exec(`CREATE TRIGGER reject_progress_retirement BEFORE UPDATE ON progress_messages BEGIN SELECT RAISE(ABORT, 'reject retirement'); END`)
				requireStoreOK(t, err)
			}
			err := s.CompleteInboxCancelledWithUIReceipt(context.Background(), 10, 7, 8)
			if fail && err == nil {
				t.Fatal("failed retirement unexpectedly committed")
			}
			if !fail {
				requireStoreOK(t, err)
			}
			var state string
			requireStoreOK(t, s.DB.QueryRow("SELECT state FROM inbox WHERE id=10").Scan(&state))
			if fail && state != "submitted" {
				t.Fatalf("failed transaction changed task state to %s", state)
			}
			requireStoreOK(t, s.Close())
			s = openTestStore(t, dir)
			requireStoreOK(t, s.DB.QueryRow("SELECT state FROM inbox WHERE id=10").Scan(&state))
			candidates, err := s.CompletedProgressMessages(0)
			requireStoreOK(t, err)
			if fail {
				if state != "uncertain" || len(candidates) != 0 {
					t.Fatalf("failed transaction persisted partial cancellation: state=%s candidates=%v", state, candidates)
				}
			} else if state != "cancelled" || len(candidates) != 1 || candidates[0].MessageID != 77 {
				t.Fatalf("restart lost cancelled progress cleanup: state=%s candidates=%v", state, candidates)
			}
		})
	}
}

func TestProgressReplacementWaitsForEveryPartAndKeepsItsBoundary(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir)
	ctx := context.Background()
	requireStoreOK(t, s.Accept(10, []byte(`{}`)))
	requireStoreOK(t, s.Submit(10, 42))
	requireStoreOK(t, s.SetProgressMessage(10, 7, 77))
	first, err := s.AppendAssistantReplies(ctx, 10, 7, 8, []string{"first part", "second part"}, "")
	requireStoreOK(t, err)
	requireStoreOK(t, s.RetireProgressMessages(10, 0, first, 2))
	for part := 0; part < 2; part++ {
		out, err := s.NextOutput()
		requireStoreOK(t, err)
		requireStoreOK(t, s.MarkOutput(out.ID, OutboxSending))
		candidates, err := s.CompletedProgressMessages(10)
		requireStoreOK(t, err)
		if len(candidates) != 0 {
			t.Fatalf("in-flight part %d allowed deletion: %+v", part, candidates)
		}
		requireStoreOK(t, s.MarkOutput(out.ID, OutboxDone))
	}
	requireStoreOK(t, s.SetProgressMessage(10, 7, 78))
	candidates, err := s.CompletedProgressMessages(10)
	requireStoreOK(t, err)
	if len(candidates) != 1 || candidates[0].MessageID != 77 {
		t.Fatalf("running cleanup must exclude the current preview: %+v", candidates)
	}
	later, err := s.AppendAssistantReplies(ctx, 10, 7, 8, []string{"later body"}, "")
	requireStoreOK(t, err)
	requireStoreOK(t, s.RetireProgressMessages(10, 0, later, 1))
	requireStoreOK(t, s.MarkOutput(later, OutboxSending))
	requireStoreOK(t, s.MarkOutput(later, OutboxFailed))
	requireStoreOK(t, s.Close())
	s = openTestStore(t, dir)
	candidates, err = s.CompletedProgressMessages(0)
	requireStoreOK(t, err)
	if len(candidates) != 1 || candidates[0].MessageID != 77 {
		t.Fatalf("restart or later failure changed the earlier replacement: %+v", candidates)
	}
}

func TestUndeliveredReplacementRetainsVisibleProgressAcrossRestart(t *testing.T) {
	for _, state := range []OutboxState{OutboxFailed, OutboxUncertain, OutboxCancelled} {
		for _, retired := range []bool{false, true} {
			name := string(state) + "/legacy"
			if retired {
				name = string(state) + "/retired"
			}
			t.Run(name, func(t *testing.T) {
				dir := t.TempDir()
				s := openTestStore(t, dir)
				requireStoreOK(t, s.Accept(10, []byte(`{}`)))
				requireStoreOK(t, s.Submit(10, 42))
				requireStoreOK(t, s.SetProgressMessage(10, 7, 77))
				first, err := s.AppendAssistantReplies(context.Background(), 10, 7, 8, []string{"delivered prefix", "visible preview tail"}, "")
				requireStoreOK(t, err)
				if retired {
					requireStoreOK(t, s.RetireProgressMessages(10, 0, first, 2))
				}
				for _, result := range []OutboxState{OutboxDone, state} {
					out, err := s.NextOutput()
					requireStoreOK(t, err)
					requireStoreOK(t, s.MarkOutput(out.ID, OutboxSending))
					requireStoreOK(t, s.MarkOutput(out.ID, result))
				}
				requireStoreOK(t, s.FinishSubmitted(10, InboxDone))
				if !retired {
					restoreProgressSchema24(t, s)
					_, err = s.DB.Exec("PRAGMA user_version=24")
					requireStoreOK(t, err)
				}
				requireStoreOK(t, s.Close())
				s = openTestStore(t, dir)
				candidates, err := s.CompletedProgressMessages(0)
				requireStoreOK(t, err)
				previews, err := s.ProgressMessages(10)
				requireStoreOK(t, err)
				if len(candidates) != 0 || len(previews) != 1 || previews[0].MessageID != 77 {
					t.Fatalf("undelivered body lost its preview: candidates=%v retained=%v", candidates, previews)
				}
			})
		}
	}
}

func TestUIReceiptSurvivesCloseAndLateRegistration(t *testing.T) {
	for _, cancelled := range []bool{false, true} {
		name := "success"
		if cancelled {
			name = "cancelled"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			s, err := Open(dir)
			requireStoreOK(t, err)
			requireStoreOK(t, s.Accept(10, []byte(`{"update_id":10}`)))
			requireStoreOK(t, s.Submit(10, 0))
			requireStoreOK(t, s.SetProgressMessage(10, 7, 77))
			if cancelled {
				requireStoreOK(t, s.CompleteInboxCancelledWithUIReceipt(context.Background(), 10, 7, 0))
			} else {
				requireStoreOK(t, s.CompleteInboxWithUIReceipt(context.Background(), 10, 7, 0))
			}
			requireStoreOK(t, s.Close())
			s, err = Open(dir)
			requireStoreOK(t, err)
			defer s.Close()
			requireStoreOK(t, s.SetProgressMessage(10, 7, 78))
			messages, err := s.CompletedProgressMessages(10)
			requireStoreOK(t, err)
			if len(messages) != 2 || messages[0].MessageID != 77 || messages[1].MessageID != 78 {
				t.Fatal("committed receipt lost cleanup authorization")
			}
			var count int
			requireStoreOK(t, s.DB.QueryRow("SELECT COUNT(*) FROM outbox WHERE inbox_id=10").Scan(&count))
			if count != 0 {
				t.Fatal("UI receipt created synthetic reply")
			}
			requireStoreOK(t, s.Accept(11, []byte(`{"update_id":11}`)))
			requireStoreOK(t, s.Submit(11, 0))
			requireStoreOK(t, s.CompleteInboxWithReplies(context.Background(), 11, 7, 0, nil))
			requireStoreOK(t, s.SetProgressMessage(11, 7, 79))
			messages, err = s.CompletedProgressMessages(11)
			requireStoreOK(t, err)
			if len(messages) != 0 {
				t.Fatal("ordinary terminal state was mistaken for UI receipt")
			}
			_, err = s.DB.Exec("DELETE FROM inbox WHERE id=10")
			requireStoreOK(t, err)
			requireStoreOK(t, s.DB.QueryRow("SELECT COUNT(*) FROM progress_ui_receipts WHERE inbox_id=10").Scan(&count))
			if count != 0 {
				t.Fatal("receipt survived root deletion")
			}
		})
	}
}

func TestUIReceiptFailureRollsBackTerminalState(t *testing.T) {
	s, err := Open(t.TempDir())
	requireStoreOK(t, err)
	defer s.Close()
	requireStoreOK(t, s.Accept(10, []byte(`{"update_id":10}`)))
	requireStoreOK(t, s.Submit(10, 0))
	requireStoreOK(t, s.SetProgressMessage(10, 7, 77))
	_, err = s.DB.Exec(`CREATE TRIGGER fail_preview_retire BEFORE UPDATE OF retired ON progress_messages BEGIN SELECT RAISE(FAIL,'fixture failure'); END`)
	requireStoreOK(t, err)
	if err = s.CompleteInboxWithUIReceipt(context.Background(), 10, 7, 0); err == nil {
		t.Fatal("expected transaction failure")
	}
	var n int
	requireStoreOK(t, s.DB.QueryRow("SELECT COUNT(*) FROM progress_ui_receipts").Scan(&n))
	if n != 0 {
		t.Fatal("receipt persisted after failed transaction")
	}
	var state string
	requireStoreOK(t, s.DB.QueryRow("SELECT state FROM inbox WHERE id=10").Scan(&state))
	if state != "submitted" {
		t.Fatal("terminal state persisted without retirement")
	}
	m, err := s.CompletedProgressMessages(10)
	requireStoreOK(t, err)
	if len(m) != 0 {
		t.Fatal("uncommitted result authorized preview deletion")
	}
}

func TestLateFormalPreviewRegistrationRollsBackOrRetiresAtomically(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	requireStoreOK(t, err)
	requireStoreOK(t, s.Accept(10, []byte(`{"update_id":10}`)))
	requireStoreOK(t, s.Submit(10, 0))
	if err = s.SetRetiredProgressMessage(10, 7, 77, 42, 1); err == nil {
		t.Fatal("missing replacement accepted")
	}
	m, err := s.ProgressMessages(10)
	requireStoreOK(t, err)
	if len(m) != 0 {
		t.Fatal("failed registration left a partial row")
	}
	requireStoreOK(t, s.CompleteInboxWithReplies(context.Background(), 10, 7, 0, []string{"fixture reply"}))
	out, err := s.NextOutput()
	requireStoreOK(t, err)
	requireStoreOK(t, s.SetRetiredProgressMessage(10, 7, 78, out.ID, 1))
	requireStoreOK(t, s.Close())
	s, err = Open(dir)
	requireStoreOK(t, err)
	defer s.Close()
	m, err = s.CompletedProgressMessages(10)
	requireStoreOK(t, err)
	if len(m) != 0 {
		t.Fatal("preview eligible before replacement delivered")
	}
	requireStoreOK(t, s.MarkOutput(out.ID, "sending"))
	requireStoreOK(t, s.MarkOutput(out.ID, "done"))
	m, err = s.CompletedProgressMessages(10)
	requireStoreOK(t, err)
	if len(m) != 1 || m[0].MessageID != 78 {
		t.Fatal("retirement boundary lost across restart")
	}
}

func TestV28UpgradeDoesNotInferUIReceiptFromTerminalState(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	requireStoreOK(t, err)
	requireStoreOK(t, s.Accept(10, []byte(`{"update_id":10}`)))
	requireStoreOK(t, s.Submit(10, 0))
	requireStoreOK(t, s.SetProgressMessage(10, 7, 77))
	requireStoreOK(t, s.CompleteInboxWithReplies(context.Background(), 10, 7, 0, nil))
	_, err = s.DB.Exec(`DROP TRIGGER delete_inbox_progress_ui_receipt; DROP TABLE progress_ui_receipts; PRAGMA user_version=28`)
	requireStoreOK(t, err)
	requireStoreOK(t, s.Close())
	s, err = Open(dir)
	requireStoreOK(t, err)
	defer s.Close()
	var version int
	requireStoreOK(t, s.DB.QueryRow("PRAGMA user_version").Scan(&version))
	if version != 29 {
		t.Fatal("expected schema 29")
	}
	pending, err := s.CompletedProgressMessages(10)
	requireStoreOK(t, err)
	if len(pending) != 0 {
		t.Fatal("migration guessed an unknown historical UI receipt")
	}
	requireStoreOK(t, s.Accept(11, []byte(`{"update_id":11}`)))
	requireStoreOK(t, s.Submit(11, 0))
	requireStoreOK(t, s.CompleteInboxWithUIReceipt(context.Background(), 11, 7, 0))
	requireStoreOK(t, s.SetProgressMessage(11, 7, 78))
	pending, err = s.CompletedProgressMessages(11)
	requireStoreOK(t, err)
	if len(pending) != 1 || pending[0].MessageID != 78 {
		t.Fatal("migrated store lost receipt")
	}
}

// Exit an isolated store fixture immediately after terminal commit, deliberately
// bypassing Close and defer. Reopening must reconstruct cleanup authorization.
func TestUIReceiptSurvivesAbruptProcessExit(t *testing.T) {
	const key = "OMP_SYNTHETIC_UI_RECEIPT_CRASH_DIR"
	if dir := os.Getenv(key); dir != "" {
		s, err := Open(dir)
		requireStoreOK(t, err)
		requireStoreOK(t, s.Accept(10, []byte(`{"update_id":10}`)))
		requireStoreOK(t, s.Submit(10, 0))
		requireStoreOK(t, s.SetProgressMessage(10, 7, 77))
		requireStoreOK(t, s.CompleteInboxWithUIReceipt(context.Background(), 10, 7, 0))
		os.Exit(17)
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestUIReceiptSurvivesAbruptProcessExit$")
	cmd.Env = []string{key + "=" + dir}
	output, err := cmd.CombinedOutput()
	if failure, ok := err.(*exec.ExitError); !ok || failure.ExitCode() != 17 {
		t.Fatalf("fixture did not reach abrupt-exit boundary: %v %s", err, output)
	}
	s, err := Open(dir)
	requireStoreOK(t, err)
	defer s.Close()
	requireStoreOK(t, s.SetProgressMessage(10, 7, 78))
	pending, err := s.CompletedProgressMessages(10)
	requireStoreOK(t, err)
	if len(pending) != 2 || pending[0].MessageID != 77 || pending[1].MessageID != 78 {
		t.Fatal("abrupt process exit lost authorized progress cleanup")
	}
	var count int
	requireStoreOK(t, s.DB.QueryRow("SELECT COUNT(*) FROM outbox").Scan(&count))
	if count != 0 {
		t.Fatal("recovery replayed or manufactured reply")
	}
}
