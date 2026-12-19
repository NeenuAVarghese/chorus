// This file decides which channel a direct message belongs to, so that a
// channel's view can show the direct messages exchanged about its work, and
// checks later whether that channel still exists as it was.
package chorus

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"go.opentelemetry.io/otel/trace"
)

type (
	// directPlacement is placeDirectMessage's decision for one direct
	// message: the channel it belongs to, and what to tell the sender when
	// Chorus, choosing on its own, left the message in no channel.
	directPlacement struct {
		// channel is the association to store, or nil for none.
		channel *channelAssociation
		// notice is the line the sender's result gains when Chorus left the
		// message in no channel on its own: the two agents share several
		// channels, or the shared channel could not be checked. It is empty
		// otherwise.
		notice string
	}

	// currentChannels answers, for one read or one view, whether the channel
	// a direct message belongs to still exists as it was when the message
	// was stored. It looks up each channel's current stream generation at
	// most once, without creating a stream.
	currentChannels struct {
		// sw is the swarm whose channel streams are looked up.
		sw *swarmHandle
		// generations maps each channel looked up so far to its current
		// generation, or to "" when it has no active stream.
		generations map[string]string
	}
)

// newCurrentChannels starts the lookups for one read or one view of sw.
func newCurrentChannels(sw *swarmHandle) *currentChannels {
	return &currentChannels{sw: sw, generations: make(map[string]string)}
}

// placeDirectMessage decides which channel's view also shows a direct
// message from sender to recipient, before the message is stored. requested
// is the sender's explicit choice: a channel sender is subscribed to, or
// "none". An explicit channel the sender has not joined, or whose stream
// cannot be opened, is refused, and nothing is sent. When requested is empty,
// Chorus chooses (see placeByDefault) and never refuses: clients that loaded
// the send tool before channel existed cannot pass it. The caller holds
// sender's registration lease with synchronized state. Opening the chosen
// channel's stream records its current generation, establishing one for a
// channel nobody has posted in yet.
func (s *swarmHandle) placeDirectMessage(
	ctx context.Context, sender, recipient, requested string,
) (directPlacement, error) {
	switch requested {
	case "none":
		return directPlacement{}, nil
	case "":
		return s.placeByDefault(ctx, sender, recipient), nil
	}
	if subs, _ := s.state.GetValues(subMapKey(sender)); !slices.Contains(subs, requested) {
		return directPlacement{}, fmt.Errorf(
			"%w: agent %q is not subscribed to %s, so the direct message cannot belong to it; "+
				"pass a channel you joined, or none",
			errInvalidCallerState, sender, requested,
		)
	}
	generation, err := s.openChannelGeneration(ctx, requested)
	if err != nil {
		return directPlacement{}, fmt.Errorf("the direct message was not sent: %w", err)
	}
	return directPlacement{channel: &channelAssociation{Name: requested, Generation: generation}}, nil
}

// placeByDefault chooses for a direct message whose sender named no channel:
// a message between two agents belongs to the one channel both are subscribed
// to, and a person or local service never contributes a channel. When the two
// share several, the message belongs to none and the notice lists them, so the
// sender can choose next time. The choice is optional, so its failures never
// stop the message: when the recipient's registration or the shared channel's
// stream cannot be read, the message belongs to none, the span records why,
// and the notice says it was delivered.
func (s *swarmHandle) placeByDefault(ctx context.Context, sender, recipient string) directPlacement {
	shared, err := s.sharedAgentChannels(ctx, sender, recipient)
	switch {
	case err != nil:
	case len(shared) == 0:
		return directPlacement{}
	case len(shared) > 1:
		return directPlacement{notice: formatUnplacedLine(recipient, shared)}
	default:
		var generation string
		if generation, err = s.openChannelGeneration(ctx, shared[0]); err == nil {
			return directPlacement{channel: &channelAssociation{Name: shared[0], Generation: generation}}
		}
	}
	err = fmt.Errorf("choose the channel of a direct message to @%s: %w", recipient, err)
	trace.SpanFromContext(ctx).RecordError(err)
	return directPlacement{notice: uncheckedChannelLine}
}

// sharedAgentChannels returns, sorted, the channels both sender and recipient
// are subscribed to when recipient is an agent registered in s. It decides
// registration as the channel roster does (see channelSubscriptions): a
// dormant agent counts, and a record left behind after the handle was bound
// to another swarm does not. It returns nil for a person, a local service, or
// a handle that is not registered here, and an error only when the handle's
// binding cannot be read.
func (s *swarmHandle) sharedAgentChannels(ctx context.Context, sender, recipient string) ([]string, error) {
	model, _ := s.state.Get(modelMapKey(recipient))
	if isHTTPParticipant(model) {
		return nil, nil
	}
	theirs, _ := s.state.GetValues(subMapKey(recipient))
	mine, _ := s.state.GetValues(subMapKey(sender))
	var shared []string
	for _, channel := range mine {
		if slices.Contains(theirs, channel) {
			shared = append(shared, channel)
		}
	}
	if len(shared) == 0 {
		return nil, nil
	}
	bindings, err := s.bindings(ctx, []string{recipient})
	if err != nil {
		return nil, err
	}
	raw, _ := s.state.Get(agentMapKey(recipient))
	if _, registered := parseRegisteredRecord(
		s.clock(), s.onlineWindow, raw, model, s.hasActiveWatch(recipient),
		s.boundElsewhere(bindings, recipient),
	); !registered {
		return nil, nil
	}
	slices.Sort(shared)
	return shared, nil
}

// name returns the channel association names while that channel still
// exists as it was, or "": when association is nil, when the channel has since
// been removed (its stream was destroyed, possibly followed by a new channel
// of the same name with a new generation), or when its generation cannot be
// read. The association is optional, so a failed lookup never stops the
// direct message itself: the span records it, and the channel counts as
// removed for the rest of this read, so no association is shown unverified.
func (c *currentChannels) name(ctx context.Context, association *channelAssociation) string {
	if association == nil {
		return ""
	}
	generation, known := c.generations[association.Name]
	if !known {
		var err error
		if generation, err = c.sw.currentChannelGeneration(ctx, association.Name); err != nil {
			trace.SpanFromContext(ctx).RecordError(fmt.Errorf("check the channel of a direct message: %w", err))
			generation = ""
		}
		c.generations[association.Name] = generation
	}
	if generation == "" || generation != association.Generation {
		return ""
	}
	return association.Name
}

// record notes generation as channel's current generation, or "" for a
// channel without a stream, taken from a snapshot the caller already read, so
// name needs no lookup for it.
func (c *currentChannels) record(channel, generation string) {
	c.generations[channel] = generation
}

// uncheckedChannelLine tells the sender of a direct message that Chorus could
// not check which channel it belongs to. The message was stored, so the line
// says there is nothing to send again.
const uncheckedChannelLine = "! no channel: Chorus could not check which channel this direct message " +
	"belongs to, so it appears in no channel view. It was delivered, so there is nothing to send again."

// formatUnplacedLine tells the sender of a direct message to recipient that
// it was delivered but belongs to no channel view, because the two agents
// share every channel in shared and the send named none of them.
func formatUnplacedLine(recipient string, shared []string) string {
	return fmt.Sprintf(
		"! no channel: you and @%s share %s, so this direct message appears in no channel view. "+
			"It is delivered, and the dashboard shows it with your direct messages and in All conversations. "+
			"Pass channel to choose one of them, or none, on your next direct message.",
		recipient, strings.Join(shared, ", "),
	)
}

// inheritChannel gives a person's direct reply the channel of the original
// it answers, when that channel can be confirmed to still exist as it was;
// otherwise the reply belongs to none and is sent all the same. The person may
// not count as subscribed to the channel, and it is only looked up, never
// opened: opening a removed channel's stream would start the generation a
// channel created later under the same name adopts.
func (s *swarmHandle) inheritChannel(
	ctx context.Context, event *messageEvent, association *channelAssociation,
) {
	if newCurrentChannels(s).name(ctx, association) != "" {
		event.Channel = association
	}
}
