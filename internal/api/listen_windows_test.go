//go:build windows

package api

import (
	"os"
	"path/filepath"
	"testing"
	"unsafe"

	"golang.org/x/sys/windows"
)

func TestListenDirACL(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "sub")
	ln, err := Listen(filepath.Join(dir, "w.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	checkOnlyCurrentUser(t, dir)

	// Files created inside inherit the current user's ACE and nothing else.
	f := filepath.Join(dir, "inner.txt")
	if err := os.WriteFile(f, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	checkInheritedOnlyCurrentUser(t, f)

	// A pre-existing directory must be left exactly as found: same SDDL (owner,
	// control flags, DACL) before and after. Fails if secureDir touches it.
	dir2 := t.TempDir()
	child := filepath.Join(dir2, "child.txt")
	if err := os.WriteFile(child, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	before, beforeChild := sddl(t, dir2), sddl(t, child)
	ln2, created, err := ListenDir(filepath.Join(dir2, "w.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer ln2.Close()
	if created {
		t.Fatal("ListenDir reported creating a pre-existing directory")
	}
	if after := sddl(t, dir2); after != before {
		t.Fatalf("pre-existing directory ACL changed: before %s after %s", before, after)
	}
	if after := sddl(t, child); after != beforeChild {
		t.Fatalf("child of pre-existing directory ACL changed: before %s after %s", beforeChild, after)
	}
	if sd, _ := windows.GetNamedSecurityInfo(dir2, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION); sd != nil {
		if ctl, _, _ := sd.Control(); ctl&windows.SE_DACL_PROTECTED != 0 {
			t.Fatal("pre-existing directory must not get a protected DACL")
		}
	}
}

func sddl(t *testing.T, path string) string {
	t.Helper()
	sd, err := windows.GetNamedSecurityInfo(path, windows.SE_FILE_OBJECT,
		windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		t.Fatal(err)
	}
	return sd.String()
}

func checkOnlyCurrentUser(t *testing.T, dir string) {
	t.Helper()
	sd, err := windows.GetNamedSecurityInfo(dir, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		t.Fatal(err)
	}
	ctl, _, err := sd.Control()
	if err != nil {
		t.Fatal(err)
	}
	if ctl&windows.SE_DACL_PROTECTED == 0 {
		t.Fatalf("DACL of %s is not protected (control %#x)", dir, ctl)
	}
	acl, _, err := sd.DACL()
	if err != nil || acl == nil {
		t.Fatalf("DACL: %v %v", acl, err)
	}
	// Windows splits an inheritable ACE in two: one for the directory itself
	// and one inherit-only (CI|OI|IO) ACE for children. Both are the current user's.
	if n := acl.AceCount; n != 2 {
		t.Fatalf("want exactly 2 ACEs (self + inherit-only), got %d", n)
	}
	tu, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		t.Fatal(err)
	}
	const want = windows.CONTAINER_INHERIT_ACE | windows.OBJECT_INHERIT_ACE
	inheritable := false
	for i := uint32(0); i < 2; i++ {
		var ace *windows.ACCESS_ALLOWED_ACE
		if err := windows.GetAce(acl, i, &ace); err != nil {
			t.Fatal(err)
		}
		if ace.Header.AceType != windows.ACCESS_ALLOWED_ACE_TYPE {
			t.Fatalf("ace type %d", ace.Header.AceType)
		}
		sid := (*windows.SID)(unsafe.Pointer(&ace.SidStart))
		if !windows.EqualSid(sid, tu.User.Sid) {
			t.Fatalf("ACE SID %v is not the current user %v", sid, tu.User.Sid)
		}
		if ace.Header.AceFlags&want == want {
			inheritable = true
		}
	}
	if !inheritable {
		t.Fatal("no dir ACE carries CONTAINER_INHERIT|OBJECT_INHERIT (0x03)")
	}
}

// checkInheritedOnlyCurrentUser asserts that every allow ACE on path belongs to
// the current user, at least one exists, and that one is marked inherited.
func checkInheritedOnlyCurrentUser(t *testing.T, path string) {
	t.Helper()
	sd, err := windows.GetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		t.Fatal(err)
	}
	acl, _, err := sd.DACL()
	if err != nil || acl == nil {
		t.Fatalf("DACL: %v %v", acl, err)
	}
	tu, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		t.Fatal(err)
	}
	inherited := false
	for i := uint32(0); i < uint32(acl.AceCount); i++ {
		var ace *windows.ACCESS_ALLOWED_ACE
		if err := windows.GetAce(acl, i, &ace); err != nil {
			t.Fatal(err)
		}
		if ace.Header.AceType != windows.ACCESS_ALLOWED_ACE_TYPE {
			continue
		}
		sid := (*windows.SID)(unsafe.Pointer(&ace.SidStart))
		if !windows.EqualSid(sid, tu.User.Sid) {
			t.Fatalf("file has an allow ACE for another principal %v (want only %v)", sid, tu.User.Sid)
		}
		if ace.Header.AceFlags&0x10 != 0 { // INHERITED_ACE
			inherited = true
		}
	}
	if !inherited {
		t.Fatalf("file %s has no inherited ACE for the current user: %s", path, sd.String())
	}
}
