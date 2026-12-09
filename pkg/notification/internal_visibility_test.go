package notification

// Internal coverage for the undeclared-role refusal (KOSD-C-59).

import "testing"

// TestCanReadRecords__refuses_an_undeclared_role verifies a session whose role
// the KOS role model does not name reads nothing (KOSD-C-59).
func TestCanReadRecords__refuses_an_undeclared_role(t *testing.T) {
	session := Session{Role: "superuser"}
	ref := ObjectRef{Kind: KindApplication, Namespace: "apps", Name: "shop"}
	source := Source{Owner: "alice", Members: []string{"bob"}}
	err := canReadRecords(session, ref, source, true)
	if err == nil {
		t.Fatal("an undeclared role read the records")
	}
	rejection, ok := err.(*Rejection)
	if !ok || rejection.Code != CodeRecordNotVisible {
		t.Fatalf("err = %v, want a record-visibility refusal", err)
	}
}
