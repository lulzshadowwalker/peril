package main

import (
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

type Args struct {
	State    *gamelogic.GameState
	Words    []string
	Username string
}

type Handler func(ch *amqp.Channel, args Args)

var commands map[string]Handler = map[string]Handler{
	"spawn": func(ch *amqp.Channel, args Args) {
		if err := args.State.CommandSpawn(args.Words); err != nil {
			slog.Error("failed to spawn", "err", err, "words", args.Words)
			return
		}
	},

	"move": func(ch *amqp.Channel, args Args) {
		move, err := args.State.CommandMove(args.Words)
		if err != nil {
			slog.Error("failed to move", "err", err, "words", args.Words)
			return
		}

		key := fmt.Sprintf("%s.%s", routing.ArmyMovesPrefix, args.Username)
		publishTopic(ch, key, move)
	},

	"status": func(ch *amqp.Channel, args Args) {
		args.State.CommandStatus()
	},

	"help": func(ch *amqp.Channel, args Args) {
		gamelogic.PrintClientHelp()
	},

	"spam": func(ch *amqp.Channel, args Args) {
		if len(args.Words) != 2 {
			fmt.Println("Usage: spam <count>")
			return
		}

		n, err := strconv.Atoi(args.Words[1])
		if err != nil || n < 0 {
			fmt.Println("<count> must be a positive integer")
			return
		}

		for range n {
			log := routing.GameLog{
				Username: args.Words[1],
				CurrentTime: time.Now().UTC(),
				Message: gamelogic.GetMaliciousLog(),
			}

			publishGameLog(ch, log)
		}
	},
}

func main() {
	slog.SetLogLoggerLevel(slog.LevelDebug)

	slog.Info("connecting")
	conn, err := amqp.Dial("amqp://guest:guest@localhost:5672/")
	if err != nil {
		slog.Error("failed to connect to message broker", "err", err)
		panic(err)
	}
	defer conn.Close()
	slog.Info("connected")

	mqch, err := conn.Channel()
	if err != nil {
		slog.Error("failed to create channel", "err", err)
		panic(err)
	}

	username, err := gamelogic.ClientWelcome()
	if err != nil {
		slog.Error("failed to welcome the client", "err", err)
		panic(err)
	}

	state := gamelogic.NewGameState(username)

	if err := pubsub.SubscribeJSON(
		conn,
		fmt.Sprintf("%s.%s", routing.PauseKey, username),
		routing.ExchangePerilDirect,
		routing.PauseKey,
		pubsub.QueueTypeTransient,
		handlerPause(state),
	); err != nil {
		panic(err)
	}

	if err := pubsub.SubscribeJSON(
		conn,
		"war",
		routing.ExchangePerilTopic,
		fmt.Sprintf("%s.%s", routing.WarRecognitionsPrefix, username),
		pubsub.QueueTypeDurable,
		handlerWar(state, mqch),
	); err != nil {
		panic(err)
	}

	// Exchange: peril_topic
	// Queue Name: E.g. army_moves.A, army_moves.B
	// Routing Key: army_moves.*
	if err := pubsub.SubscribeJSON(
		conn,
		fmt.Sprintf("%s.%s", routing.ArmyMovesPrefix, username),
		routing.ExchangePerilTopic,
		fmt.Sprintf("%s.*", routing.ArmyMovesPrefix),
		pubsub.QueueTypeTransient,
		handlerMove(state, mqch),
	); err != nil {
		panic(err)
	}

	for {
		words := gamelogic.GetInput()
		if len(words) == 0 {
			continue
		}

		cmd := strings.ToLower(strings.TrimSpace(words[0]))
		if cmd == "exit" {
			gamelogic.PrintQuit()
			break
		}

		if fn, ok := commands[cmd]; ok {
			args := Args{
				State:    state,
				Words:    words,
				Username: username,
			}
			fn(mqch, args)
			continue
		}

		fmt.Println("what ..")

	}

	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGTERM, syscall.SIGINT)
	<-ch

	slog.Info("shutting down")
}

func handlerPause(state *gamelogic.GameState) func(routing.PlayingState) pubsub.AckType {
	return func(s routing.PlayingState) pubsub.AckType {
		state.HandlePause(s)
		fmt.Print("> ")

		return pubsub.Ack
	}
}

func handlerWar(state *gamelogic.GameState, ch *amqp.Channel) func(gamelogic.RecognitionOfWar) pubsub.AckType {
	return func(rw gamelogic.RecognitionOfWar) pubsub.AckType {
		defer fmt.Print("> ")

		outcome, winner, loser := state.HandleWar(rw)
		var message string
		ack := pubsub.NackDiscard
		switch outcome {
		case gamelogic.WarOutcomeNotInvolved:
			ack = pubsub.NackRequeue
		case gamelogic.WarOutcomeOpponentWon, gamelogic.WarOutcomeYouWon:
			message = fmt.Sprintf("%s won a war against %s", winner, loser)
			ack = pubsub.Ack
		case gamelogic.WarOutcomeDraw:
			message = fmt.Sprintf("A war between %s and %s resulted in a draw", winner, loser)
			ack = pubsub.Ack
		case gamelogic.WarOutcomeNoUnits:
			ack = pubsub.NackDiscard
		}

		if message == "" {
			return ack
		}

		gamelog := routing.GameLog{
			CurrentTime: time.Now().UTC(),
			Username:    state.GetUsername(),
			Message:     message,
		}
		// hmm I don't like this
		if err := publishGameLog(ch, gamelog); err != nil {
			return pubsub.NackRequeue
		}

		return ack
	}
}

func publishGameLog(ch *amqp.Channel, gamelog routing.GameLog) error {
	return pubsub.PublishGob(
		ch,
		routing.ExchangePerilTopic,
		fmt.Sprintf("%s.%s", routing.GameLogSlug, gamelog.Username),
		gamelog,
	)
}

func handlerMove(state *gamelogic.GameState, ch *amqp.Channel) func(gamelogic.ArmyMove) pubsub.AckType {
	return func(m gamelogic.ArmyMove) pubsub.AckType {
		outcome := state.HandleMove(m)
		fmt.Print("> ")

		switch outcome {
		case gamelogic.MoveOutComeSafe:
			return pubsub.Ack

		case gamelogic.MoveOutcomeMakeWar:
			key := fmt.Sprintf("%s.%s", routing.WarRecognitionsPrefix, m.Player.Username)
			val := gamelogic.RecognitionOfWar{
				Attacker: m.Player,
				Defender: state.GetPlayerSnap(),
			}

			err := publishTopic(ch, key, val)
			if err != nil {
				return pubsub.NackRequeue
			}

			return pubsub.Ack

		default:
			// I feel like I would typically also Ack this since it's a business logic thing
			// and not a failure per se ?
			return pubsub.NackDiscard
		}
	}
}

func publishTopic(ch *amqp.Channel, key string, val any) error {
	return pubsub.PublishJSON(
		ch,
		routing.ExchangePerilTopic,
		key,
		val,
	)
}
