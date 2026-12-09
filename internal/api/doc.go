// Package api implements the server side of the local JSON-RPC 2.0 control
// API of the wire daemon: newline-delimited JSON over a unix-domain socket.
// The client, the shared protocol constants/types and the error mapping live
// in the public package github.com/jerrybalmer1/parallel.wire/wire.
//
// Methods (params -> result):
//
//	session.create{kind,argv,env?,cwd?,cols?,rows?,id?} -> Info
//	session.list{all?,limit?} -> []Info
//	session.get{session} -> Info
//	session.kill{session,sig?} -> {}
//	session.input{session,data(base64)} -> {}
//	session.resize{session,cols,rows} -> {}
//	session.snapshot{session} -> Snapshot
//	session.wait{session,text?,regex?,stable_ms?,hash_not?,exited?,timeout_ms?} -> WaitResult
//	session.close_stdin{session} -> {}
//	stream.subscribe{session,stream,snapshot?} -> {subscription,snapshot?}
//	events.subscribe{session,from_seq?,stream?,type?} -> {subscription}
//	unsubscribe{subscription} -> {}
//
// Notifications (server -> client, no id):
//
//	stream.data {subscription,session,stream,data(base64),dropped?}
//	stream.end  {subscription,session,stream}
//	events.event{subscription,event(Envelope)}
//	events.end  {subscription,session}
//
// Error codes: -32700 parse error, -32600 invalid request, -32601 unknown
// method, -32602 invalid params (ErrInvalid), -32001 not found (ErrNotFound),
// -32002 not running (ErrNotRunning), -32003 limit (ErrLimit), -32004 closed
// (ErrClosed), -32005 not recorded (ErrNotRecorded), -32000 other.
//
// session.wait is answered asynchronously (it does not block the connection)
// and is cancelled when the connection closes.
//
// # Access control
//
// On unix Listen creates the socket's directory 0700 and the socket 0600; the
// socket's file mode is the access boundary. On Windows the API is still a
// unix-domain socket (AF_UNIX), but file modes are not enforced there, so
// Listen instead sets an ACL on the socket's parent directory (only when
// Listen creates it; a pre-existing directory is never touched, since replacing
// its ACL would rewrite every child's; by default under the user's profile, see
// wire.DefaultSocketPath): a protected DACL (no inheritance from the parent)
// with ACEs granting full control only to the current user's SID, inherited
// by files and subdirectories created inside. Listen
// fails if the ACL cannot be applied. Put the socket in a directory only you
// can reach, or let Listen create it.
// A stale socket file (AF_UNIX files persist after the listener closes) is
// removed by Listen only if nothing answers on it.
package api
