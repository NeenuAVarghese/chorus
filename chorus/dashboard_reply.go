// This file resolves the original message selected in the dashboard before a
// human reply is stored and wakes its recipient.
package chorus

import (
	"context"
	"errors"
	"strings"
)

// errInvalidReply refuses a reply whose original does not belong to the
// selected conversation. The author can reopen the question or send a new post.
var errInvalidReply = errors.New("the original message is no longer available for this reply. Reopen it or cancel the reply to send a new message")

// resolveDashboardReply reads one exact published entry from the conversation
// the person is answering. In a channel the publication holds the target's
// lease. A DM can only quote an incoming message from the recipient, so it
// reads the person's inbox without taking a second publication lease. It also
// returns the original's channel association, which a direct reply keeps.
func (s *swarmHandle) resolveDashboardReply(
	ctx context.Context, sender, target string, position messagePosition,
) (*messageReply, *channelAssociation, error) {
	source := target
	direct := strings.HasPrefix(target, "@")
	if direct {
		source = "@" + sender
	}
	generation, entry, err := s.replayTargetPosition(ctx, source, position.Anchor)
	if err != nil {
		return nil, nil, err
	}
	if generation != position.Generation || entry.ID() != position.Anchor {
		return nil, nil, errInvalidReply
	}
	parent, ok := decodeStoredEntry(ctx, entry, source)
	head, _ := s.state.Get(headMapKey(source))
	if !ok || parent.Seq <= 0 || parent.Seq > parseSeq(head) || parent.Gone != "" || parent.Departure != nil ||
		parent.Sender == "" || parent.Text == "" || direct && target != "@"+parent.Sender {
		return nil, nil, errInvalidReply
	}
	return &messageReply{
		Position: position, Seq: parent.Seq, Sender: parent.Sender, Text: parent.Text,
	}, parent.Channel, nil
}
