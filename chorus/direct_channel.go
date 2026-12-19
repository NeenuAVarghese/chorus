// This file decides which channel a direct message belongs to, so that a
// channel's view can show the direct messages exchanged about its work, and
// checks later whether that channel still exists as it was.
package chorus

import (
	"context"
	"fmt"
	"slices"
	"strings"
)

type (
	// directPlacement is placeDirectMessage's decision for one direct
	// message: the channel it belongs to, or, when the sender left the choice
	// to Chorus between several shared channels, those channels.
	directPlacement struct {
		// channel is the association to store, or nil for none.
		channel *channelAssociation
		// shared lists the channels both agents share when there were too
		// many to choose from. It is empty otherwise.
		shared []string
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
// message from sender to recipient. requested is the sender's explicit
// choice: a channel sender is subscribed to, or "none". When requested is
// empty, a message between two agents belongs to the one channel both are
// subscribed to; a person or local service never contributes a channel. When
// they share several, the message belongs to none and the result lists them,
// so the sender can choose next time: clients that loaded the send tool before
// channel existed cannot pass it, so leaving it out is never refused. The
// caller holds sender's registration lease with synchronized state. Opening
// the chosen channel's stream records its current generation, establishing
// one for a channel nobody has posted in yet.
func (s *swarmHandle) placeDirectMessage(
	ctx context.Context, sender, recipient, requested string,
) (directPlacement, error) {
	switch requested {
	case "none":
		return directPlacement{}, nil
	case "":
		shared := s.sharedAgentChannels(sender, recipient)
		if len(shared) > 1 {
			return directPlacement{shared: shared}, nil
		}
		if len(shared) == 0 {
			return directPlacement{}, nil
		}
		requested = shared[0]
	default:
		if subs, _ := s.state.GetValues(subMapKey(sender)); !slices.Contains(subs, requested) {
			return directPlacement{}, fmt.Errorf(
				"%w: agent %q is not subscribed to %s, so the direct message cannot belong to it; "+
					"pass a channel you joined, or none",
				errInvalidCallerState, sender, requested,
			)
		}
	}
	generation, err := s.openChannelGeneration(ctx, requested)
	if err != nil {
		return directPlacement{}, err
	}
	return directPlacement{channel: &channelAssociation{Name: requested, Generation: generation}}, nil
}

// sharedAgentChannels returns, sorted, the channels both sender and recipient
// are subscribed to when recipient is a registered agent. It returns nil for a
// person, a local service, an unknown handle, or a registration that ended.
func (s *swarmHandle) sharedAgentChannels(sender, recipient string) []string {
	if model, _ := s.state.Get(modelMapKey(recipient)); isHTTPParticipant(model) {
		return nil
	}
	raw, _ := s.state.Get(agentMapKey(recipient))
	if rec, valid := parseAgentRecord(raw); !valid || rec.ended() {
		return nil
	}
	theirs, _ := s.state.GetValues(subMapKey(recipient))
	mine, _ := s.state.GetValues(subMapKey(sender))
	var shared []string
	for _, channel := range mine {
		if slices.Contains(theirs, channel) {
			shared = append(shared, channel)
		}
	}
	slices.Sort(shared)
	return shared
}

// name returns the channel association names, or "" when association is nil
// or names a channel that has since been removed: its stream was destroyed,
// possibly followed by a new channel of the same name with a new generation.
func (c *currentChannels) name(ctx context.Context, association *channelAssociation) (string, error) {
	if association == nil {
		return "", nil
	}
	generation, known := c.generations[association.Name]
	if !known {
		var err error
		generation, err = c.sw.currentChannelGeneration(ctx, association.Name)
		if err != nil {
			return "", err
		}
		c.generations[association.Name] = generation
	}
	if generation == "" || generation != association.Generation {
		return "", nil
	}
	return association.Name, nil
}

// record notes generation as channel's current generation, or "" for a
// channel without a stream, taken from a snapshot the caller already read, so
// name needs no lookup for it.
func (c *currentChannels) record(channel, generation string) {
	c.generations[channel] = generation
}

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
// it answers, when that channel still exists as it was. The person may not
// count as subscribed to it, and the channel is only looked up, never opened:
// opening a removed channel's stream would start the generation a channel
// created later under the same name adopts.
func (s *swarmHandle) inheritChannel(
	ctx context.Context, event *messageEvent, association *channelAssociation,
) error {
	name, err := newCurrentChannels(s).name(ctx, association)
	if err != nil || name == "" {
		return err
	}
	event.Channel = association
	return nil
}
