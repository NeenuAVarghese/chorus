// This file tests the local owner proof and Herdr frame handling.
package hcdriver

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestObservationOwners requires a unique, verified local foreground process.
func TestObservationOwners(t *testing.T) {
	b := observationBindings()
	for _, tc := range []struct {
		name  string
		terms []Terminal
		want  string
	}{
		{name: "one foreground owner", terms: []Terminal{observableTerminal("t1", 73)}, want: "t1"},
		{name: "foreground changed", terms: []Terminal{observableTerminal("t1", 74)}},
		{name: "two live owners", terms: []Terminal{observableTerminal("t1", 73), observableTerminal("t2", 73)}},
		{name: "duplicate with mismatched foreground", terms: []Terminal{observableTerminal("t1", 73), observableTerminal("t2", 74)}},
		{name: "remote label cannot claim a local owner", terms: []Terminal{observableTerminal("remote/t1", 73), observableTerminal("t2", 73)}, want: "t2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, b.observationOwners(slices.Values(tc.terms), "work")["builder"].Address)
		})
	}
}

// TestObserveVerifiesAttachOwner checks the attach reply and events that
// precede the subscription reply before allowing the first terminal paint.
func TestObserveVerifiesAttachOwner(t *testing.T) {
	for _, tc := range []struct {
		name       string
		foreground int
		early      string
		want       error
	}{
		{name: "unchanged attach owner", foreground: 73},
		{name: "foreground changed between subscribe and attach", foreground: 74, want: ErrTerminalUnavailable},
		{name: "early status event", foreground: 73, early: `{"seq":10,"terminal":"t1","type":"status"}`},
		{name: "early invalidating event", foreground: 73, early: `{"seq":10,"terminal":"t1","type":"foreground","data":{"pid":74}}`, want: ErrTerminalUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var wire bytes.Buffer
			writer := &Observation{conn: &wire}
			wire.WriteString(`{"jsonrpc":"2.0","id":1,"result":{"framed":true}}` + "\n")
			if tc.early != "" {
				event := `{"jsonrpc":"2.0","method":"event","params":` + tc.early + "}\n"
				require.NoError(t, writer.writeFrame(5, observationData, []byte(event)))
			}
			writeObservationTestReply(t, writer, 2, map[string]any{
				"channel": 5, "seq": 9, "terminals": []Terminal{observableTerminal("t1", 73)},
			})
			grid := struct {
				Terminal
				Cols, Rows int
			}{observableTerminal("t1", tc.foreground), 80, 24}
			writeObservationTestReply(t, writer, 3, map[string]any{"channel": 6, "terminal": grid})

			conn := struct {
				io.Reader
				io.Writer
			}{Reader: bytes.NewReader(wire.Bytes()), Writer: io.Discard}
			observation, paint, err := observationBindings().Observe(conn, "work", "builder")
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
				require.Nil(t, observation)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, TerminalPaint{Cols: 80, Rows: 24}, paint)
		})
	}
}

// TestObservationStopsAtOwnershipChanges puts output behind each event. An
// event that defeats the proof has to close the pane before delivering it.
func TestObservationStopsAtOwnershipChanges(t *testing.T) {
	for _, tc := range []struct {
		name  string
		event string
		close bool
	}{
		{name: "status update", event: `"method":"event","params":{"seq":10,"terminal":"t1","type":"status"}`},
		{name: "bound label removed", event: `"method":"event","params":{"terminal":"t1","type":"labels","data":{"labels":{}}}`, close: true},
		{name: "missed events", event: `"method":"missed","params":{"seq":10,"terminals":[]}`, close: true},
		{name: "new same-label terminal", event: `"method":"event","params":{"seq":10,"terminal":"t2","type":"created"}`, close: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var wire bytes.Buffer
			writer := &Observation{conn: &wire}
			require.NoError(t, writer.writeFrame(5, observationData, []byte("{"+tc.event+"}\n")))
			require.NoError(t, writer.writeFrame(6, observationData, []byte("later output")))
			conn := struct {
				io.Reader
				io.Writer
			}{Reader: &wire, Writer: io.Discard}
			observation := &Observation{
				conn: conn, reader: bufio.NewReader(conn), events: 5, output: 6,
				terminal: observableTerminal("t1", 73),
			}
			paint, err := observation.Next()
			if tc.close {
				require.ErrorIs(t, err, io.EOF)
				require.Empty(t, paint.Output)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, "later output", string(paint.Output))
		})
	}
}

// TestObservationInventorySignalsChanges verifies that local waiters see
// foreground changes and connection loss for their swarm.
func TestObservationInventorySignalsChanges(t *testing.T) {
	b := observationBindings()
	local, stopLocal := b.WatchObservation("work")
	defer stopLocal()
	other, stopOther := b.WatchObservation("other")
	defer stopOther()
	term := observableTerminal("t1", 73)
	b.live.replace(map[string]Terminal{term.Address: term})
	require.Len(t, local, 1)
	<-local
	require.True(t, b.ObservableHandles("work")["builder"])
	require.Empty(t, other)

	b.live.put(term)
	require.Empty(t, local)
	term.Foreground = &Foreground{PID: 74, Argv: []string{"another-program"}}
	b.live.put(term)
	require.Len(t, local, 1)
	<-local
	require.False(t, b.ObservableHandles("work")["builder"])

	b.live.replace(nil)
	require.Len(t, local, 1)
	require.Empty(t, b.ObservableHandles("work"))
	require.Empty(t, other)
}

// TestObservationInventorySignalsLabelMove wakes both the prior swarm, which
// loses the terminal, and the destination, which can now offer it.
func TestObservationInventorySignalsLabelMove(t *testing.T) {
	b := observationBindings()
	term := observableTerminal("t1", 73)
	b.live.replace(map[string]Terminal{term.Address: term})
	previous, stopPrevious := b.WatchObservation("work")
	defer stopPrevious()
	destination, stopDestination := b.WatchObservation("other")
	defer stopDestination()

	// Herdr sends a new record when it changes labels.
	moved := observableTerminal("t1", 73)
	moved.Labels[swarmLabel] = "other"
	b.live.put(moved)
	require.Len(t, previous, 1)
	require.Len(t, destination, 1)
	require.Empty(t, b.ObservableHandles("work"))
	require.True(t, b.ObservableHandles("other")["builder"])
}

// observationBindings recognizes the one process lifetime used by the fixtures.
func observationBindings() *Bindings {
	return NewBindings(nil, "sh", func(pid int) bool { return pid == 73 }, func(pid int) string {
		if pid == 73 {
			return "start"
		}
		return ""
	})
}

// observableTerminal assigns a shell-backed terminal to the same participant.
func observableTerminal(address string, foreground int) Terminal {
	pid := 3
	return Terminal{
		Address: address, State: "live", PID: &pid,
		Labels: map[string]string{
			swarmLabel: "work", handleLabel: "builder", boundLabel: "73", processIdentityLabel: "73:start",
		},
		Foreground: &Foreground{PID: foreground, Argv: []string{"agent"}},
	}
}

// writeObservationTestReply queues a framed response for the core side.
func writeObservationTestReply(t *testing.T, writer *Observation, id int, result any) {
	t.Helper()
	data, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
	require.NoError(t, err)
	require.NoError(t, writer.writeFrame(0, observationData, data))
}
