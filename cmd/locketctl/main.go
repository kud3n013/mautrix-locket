package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"go.mau.fi/mautrix-locket/pkg/locket"
	"go.mau.fi/mautrix-locket/pkg/media"
)

const usage = `Usage: locketctl <command>
  login
  feed [--fields]
  reactions [--fields] MOMENT_ID
  watch-chat
  send-dm [--moment ID] FRIEND_UID TEXT
  post-image (--to FRIEND_UID | --all) [--caption TEXT] FILE

Set LOCKET_FIREBASE_API_KEY and either LOCKET_REFRESH_TOKEN or LOCKET_EMAIL and LOCKET_PASSWORD.
send-dm and post-image reach real people. --fields prints field names only, without content.`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, describe(err))
		os.Exit(1)
	}
}

// describe adds the exact rejection, which the bridge itself never logs.
func describe(err error) string {
	var he *locket.HTTPError
	if !errors.As(err, &he) {
		return err.Error()
	}
	return fmt.Sprintf("%v\nstatus: %d\nbody: %s", err, he.Status, he.Body)
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] == "--help" || args[0] == "-h" {
		fmt.Println(usage)
		return nil
	}
	cmd := args[0]
	f := flag.NewFlagSet(cmd, flag.ContinueOnError)
	f.Usage = func() { fmt.Fprintln(os.Stderr, usage) }
	var to, caption, moment, ffmpeg string
	var all, fields bool
	n := 0
	switch cmd {
	case "login", "watch-chat":
	case "feed", "reactions":
		if cmd == "reactions" {
			n = 1
		}
		f.BoolVar(&fields, "fields", false, "print field names only")
	case "send-dm":
		n = 2
		f.StringVar(&moment, "moment", "", "linked moment ID")
	case "post-image":
		n = 1
		f.StringVar(&to, "to", "", "friend UID")
		f.BoolVar(&all, "all", false, "send to all friends")
		f.StringVar(&caption, "caption", "", "image caption")
		f.StringVar(&ffmpeg, "ffmpeg", "ffmpeg", "ffmpeg executable")
	default:
		return errors.New(usage)
	}
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	if f.NArg() != n {
		return errors.New(usage)
	}
	if cmd == "post-image" && (all == (to != "") || to != "" && !locket.ValidID(to)) {
		return errors.New("choose exactly one of --to FRIEND_UID or --all")
	}
	token := os.Getenv("LOCKET_REFRESH_TOKEN")
	api := locket.NewClient(locket.Session{RefreshToken: token})
	var s locket.Session
	var err error
	if token != "" {
		s, err = api.RefreshSession(ctx)
	} else {
		s, err = api.LoginWithEmail(ctx, os.Getenv("LOCKET_EMAIL"), os.Getenv("LOCKET_PASSWORD"))
	}
	if err != nil {
		return err
	}
	switch cmd {
	case "login":
		fmt.Println("Authenticated as", s.UID)
	case "reactions":
		if fields {
			names, err := api.MomentReactionFields(ctx, f.Arg(0))
			if err != nil {
				return err
			}
			fmt.Println(strings.Join(names, "\n"))
			return nil
		}
		reactions, err := api.GetMomentReactions(ctx, f.Arg(0))
		if err != nil {
			return err
		}
		for _, r := range reactions {
			fmt.Printf("%s %s x%d\n", r.UserUID, r.Emoji, r.Count)
		}
	case "feed":
		if fields {
			names, err := api.FeedFields(ctx)
			if err != nil {
				return err
			}
			fmt.Println(strings.Join(names, "\n"))
			return nil
		}
		b, err := api.GetLatestMoments(ctx, "", 0)
		if err != nil {
			return err
		}
		for _, m := range b.Moments {
			fmt.Printf("%s %s %s %q\n", m.CreatedAt.UTC(), m.AuthorUID, m.ID, m.Caption)
		}
	case "watch-chat":
		return api.WatchChat(ctx, time.Now(), func(m locket.ChatMessage) {
			fmt.Printf("%s %s -> %s %q\n", m.Timestamp.UTC(), m.SenderUID, m.ReceiverUID, m.Body)
		}, func(err error) { fmt.Fprintln(os.Stderr, err) })
	case "send-dm":
		id, err := api.SendChatMessage(ctx, f.Arg(0), f.Arg(1), moment)
		if err != nil {
			return err
		}
		fmt.Println("Sent", id)
	case "post-image":
		file, err := os.Open(f.Arg(0))
		if err != nil {
			return err
		}
		defer file.Close()
		raw, err := io.ReadAll(io.LimitReader(file, media.MaxInput+1))
		if err != nil {
			return err
		}
		image, _, err := media.Convert(ctx, ffmpeg, raw, false)
		if err != nil {
			return err
		}
		link, err := api.UploadMedia(ctx, image, "image/webp")
		if err != nil {
			return err
		}
		req := locket.PostMomentRequest{Caption: caption, ThumbnailURL: link}
		if !all {
			req.Recipients = []string{to}
		}
		id, err := api.PostMoment(ctx, req)
		if err != nil {
			return err
		}
		fmt.Println("Posted", id)
	}
	return nil
}
