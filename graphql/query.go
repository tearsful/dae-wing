/*
 * SPDX-License-Identifier: AGPL-3.0-only
 * Copyright (c) 2023, daeuniverse Organization <team@v2raya.org>
 */

package graphql

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/daeuniverse/dae-wing/common"
	"github.com/daeuniverse/dae-wing/dae"
	"github.com/daeuniverse/dae-wing/db"
	"github.com/daeuniverse/dae-wing/geoupdate"
	"github.com/daeuniverse/dae-wing/graphql/service/config"
	"github.com/daeuniverse/dae-wing/graphql/service/dns"
	"github.com/daeuniverse/dae-wing/graphql/service/general"
	"github.com/daeuniverse/dae-wing/graphql/service/group"
	"github.com/daeuniverse/dae-wing/graphql/service/node"
	"github.com/daeuniverse/dae-wing/graphql/service/routing"
	"github.com/daeuniverse/dae-wing/graphql/service/subscription"
	"github.com/daeuniverse/dae-wing/graphql/service/user"
	daeConfig "github.com/daeuniverse/dae/config"
	"github.com/daeuniverse/dae/pkg/config_parser"
	"github.com/golang-jwt/jwt/v5"
	"github.com/graph-gophers/graphql-go"
	"github.com/tidwall/gjson"
	"golang.org/x/crypto/sha3"
	"gorm.io/gorm"
)

type queryResolver struct{}

func (r *queryResolver) HealthCheck() int32 {
	return 1
}
func hashPassword(salt []byte, password string) (string, error) {
	h := sha3.NewShake256()
	_, err := h.Write(salt)
	if err != nil {
		return "", err
	}
	_, err = h.Write([]byte(password))
	if err != nil {
		return "", err
	}
	var hash [32]byte
	_, err = io.ReadFull(h, hash[:])
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(hash[:]), nil
}
func getToken(
	d *gorm.DB,
	username string,
	password string) (string, error) {
	var m db.User
	// Check username.
	q := d.Model(&db.User{}).Where("username = ?", username).First(&m)
	if q.Error != nil || q.RowsAffected == 0 {
		return "", fmt.Errorf("incorrect username or password")
	}
	// Check password.
	hashedPassword, err := hashPassword([]byte(m.JwtSecret), password)
	if err != nil {
		return "", err
	}
	if hashedPassword != m.PasswordHash {
		return "", fmt.Errorf("incorrect username or password")
	}

	// File a token.
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"role": "admin",
		"sub":  m.Username,
		"exp":  time.Now().Add(30 * time.Hour * 24).UTC().Unix(),
	})
	// Sign and get the complete encoded token as a string using the secret
	return token.SignedString([]byte(m.JwtSecret))
}

func (r *queryResolver) Token(args *struct {
	Username string
	Password string
}) (string, error) {
	return getToken(db.DB(context.TODO()), args.Username, args.Password)
}
func numberUsers(d *gorm.DB) (int32, error) {
	var cnt int64
	if err := d.Model(&db.User{}).Count(&cnt).Error; err != nil {
		return 0, err
	}
	return int32(cnt), nil

}
func (r *queryResolver) NumberUsers() (int32, error) {
	return numberUsers(db.DB(context.TODO()))
}

func userFromContext(ctx context.Context) (u *db.User, err error) {
	_user := ctx.Value("user")
	if _user == nil {
		return nil, fmt.Errorf("failed to get user")
	}
	u, ok := _user.(*db.User)
	if !ok {
		return nil, fmt.Errorf("failed to get user")
	}
	return u, nil
}
func (r *queryResolver) JsonStorage(ctx context.Context, args *struct {
	Paths *[]string
}) ([]string, error) {
	u, err := userFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if args.Paths == nil {
		return []string{u.JsonStorage}, nil
	}
	results := gjson.GetMany(u.JsonStorage, *args.Paths...)
	var ret []string
	for _, r := range results {
		ret = append(ret, r.String())
	}
	return ret, nil
}
func (r *queryResolver) User(ctx context.Context) (*user.Resolver, error) {
	u, err := userFromContext(ctx)
	if err != nil {
		return nil, err
	}
	return &user.Resolver{User: u}, nil
}

func (r *queryResolver) General() (*general.Resolver, error) {
	schema, err := SchemaString()
	if err != nil {
		return nil, err
	}
	return &general.Resolver{
		GraphqlSchema: schema,
	}, nil
}

type GeoUpdateScheduleResolver struct {
	Cron        string
	DefaultCron string
}

func (r *queryResolver) GeoUpdateSchedule() (*GeoUpdateScheduleResolver, error) {
	expr, err := geoupdate.GetCron()
	if err != nil {
		return nil, err
	}
	return &GeoUpdateScheduleResolver{
		Cron:        expr,
		DefaultCron: geoupdate.DefaultCron,
	}, nil
}

type GeoUpdateProgressResolver struct {
	Active     bool
	Phase      string
	FileName   string
	FileIndex  int32
	FileTotal  int32
	BytesRead  int32
	BytesTotal int32
	Percent    float64
	Message    string
	Error      string
}

func (r *queryResolver) GeoUpdateProgress() (*GeoUpdateProgressResolver, error) {
	p := geoupdate.GetProgress()
	// Clamp to GraphQL Int range; geofiles are << 2GiB.
	clamp := func(v int64) int32 {
		if v < 0 {
			return -1
		}
		if v > int64(^uint32(0)>>1) {
			return int32(^uint32(0) >> 1)
		}
		return int32(v)
	}
	return &GeoUpdateProgressResolver{
		Active:     p.Active,
		Phase:      p.Phase,
		FileName:   p.FileName,
		FileIndex:  p.FileIndex,
		FileTotal:  p.FileTotal,
		BytesRead:  clamp(p.BytesRead),
		BytesTotal: clamp(p.BytesTotal),
		Percent:    p.Percent,
		Message:    p.Message,
		Error:      p.Error,
	}, nil
}

type NodeLatencyResolver struct {
	Link      string
	LatencyMs *int32
	Alive     bool
	Message   string
	CheckedAt *graphql.Time
	RecentMs  []int32
	RecentAt  []*graphql.Time
}

func (r *queryResolver) NodeLatencies() ([]*NodeLatencyResolver, error) {
	cp, err := dae.ControlPlane()
	if err != nil {
		if errors.Is(err, dae.ErrControlPlaneNotInit) {
			return []*NodeLatencyResolver{}, nil
		}
		return nil, err
	}
	snaps := cp.SnapshotNodeLatencies()
	out := make([]*NodeLatencyResolver, 0, len(snaps))
	for _, s := range snaps {
		recent := s.RecentMs
		if recent == nil {
			recent = []int32{}
		}
		recentAt := make([]*graphql.Time, len(recent))
		for i := range recent {
			if i < len(s.RecentAt) && !s.RecentAt[i].IsZero() {
				at := s.RecentAt[i]
				recentAt[i] = &graphql.Time{Time: at}
			}
		}
		item := &NodeLatencyResolver{
			Link:      s.Link,
			LatencyMs: s.LatencyMs,
			Alive:     s.Alive,
			Message:   s.Message,
			RecentMs:  recent,
			RecentAt:  recentAt,
		}
		if !s.CheckedAt.IsZero() {
			item.CheckedAt = &graphql.Time{Time: s.CheckedAt}
		}
		out = append(out, item)
	}
	return out, nil
}
func (r *queryResolver) Configs(args *struct {
	ID       *graphql.ID
	Selected *bool
}) (rs []*config.Resolver, err error) {
	// Check if query specific ID.
	var id uint
	q := db.DB(context.TODO()).Model(&db.Config{})
	if args.ID != nil {
		id, err = common.DecodeCursor(*args.ID)
		if err != nil {
			return nil, err
		}
		q = q.Where("id = ?", id)
	}
	if args.Selected != nil {
		q = q.Where("selected = ?", *args.Selected)
	}
	// Get configs from DB.
	var models []db.Config
	if err = q.Find(&models).Error; err != nil {
		return nil, err
	}
	for i := range models {
		m := &models[i]
		c, err := dae.ParseConfig(&m.Global, nil, nil)
		if err != nil {
			return nil, err
		}
		rs = append(rs, &config.Resolver{
			DaeGlobal: &c.Global,
			Model:     m,
		})
	}
	return rs, nil
}

func (r *queryResolver) Dnss(args *struct {
	ID       *graphql.ID
	Selected *bool
}) (rs []*dns.Resolver, err error) {
	// Check if query specific ID.
	var id uint
	q := db.DB(context.TODO()).Model(&db.Dns{})
	if args.ID != nil {
		id, err = common.DecodeCursor(*args.ID)
		if err != nil {
			return nil, err
		}
		q = q.Where("id = ?", id)
	}
	if args.Selected != nil {
		q = q.Where("selected = ?", *args.Selected)
	}
	// Get dns from DB.
	var models []db.Dns
	if err = q.Find(&models).Error; err != nil {
		return nil, err
	}
	for i := range models {
		m := &models[i]
		c, err := dae.ParseConfig(nil, &m.Dns, nil)
		if err != nil {
			return nil, err
		}
		rs = append(rs, &dns.Resolver{
			DaeDns: &c.Dns,
			Model:  m,
		})
	}
	return rs, nil
}

func (r *queryResolver) Routings(args *struct {
	ID       *graphql.ID
	Selected *bool
}) (rs []*routing.Resolver, err error) {
	// Check if query specific ID.
	var id uint
	q := db.DB(context.TODO()).Model(&db.Routing{})
	if args.ID != nil {
		id, err = common.DecodeCursor(*args.ID)
		if err != nil {
			return nil, err
		}
		q = q.Where("id = ?", id)
	}
	if args.Selected != nil {
		q = q.Where("selected = ?", *args.Selected)
	}
	// Get routing from DB.
	var models []db.Routing
	if err = q.Find(&models).Error; err != nil {
		return nil, err
	}
	for i := range models {
		m := &models[i]
		c, err := dae.ParseConfig(nil, nil, &m.Routing)
		if err != nil {
			return nil, err
		}
		rs = append(rs, &routing.Resolver{
			DaeRouting: &c.Routing,
			Model:      m,
		})
	}
	return rs, nil
}

func (r *queryResolver) ConfigFlatDesc() []*dae.FlatDesc {
	return dae.ExportFlatDesc()
}
func (r *queryResolver) ParsedRouting(args *struct{ Raw string }) (rr *routing.DaeResolver, err error) {
	sections, err := config_parser.Parse("global{} routing {" + args.Raw + "}")
	if err != nil {
		return nil, err
	}
	conf, err := daeConfig.New(sections)
	if err != nil {
		return nil, err
	}
	return &routing.DaeResolver{
		Routing: &conf.Routing,
	}, nil
}
func (r *queryResolver) ParsedDns(args *struct{ Raw string }) (dr *dns.DnsResolver, err error) {
	sections, err := config_parser.Parse("global{} dns {" + args.Raw + "} routing{}")
	if err != nil {
		return nil, err
	}
	conf, err := daeConfig.New(sections)
	if err != nil {
		return nil, err
	}
	return &dns.DnsResolver{
		Dns: &conf.Dns,
	}, nil
}
func (r *queryResolver) Subscriptions(args *struct{ ID *graphql.ID }) (rs []*subscription.Resolver, err error) {
	q := db.DB(context.TODO()).
		Model(&db.Subscription{})
	if args.ID != nil {
		id, err := common.DecodeCursor(*args.ID)
		if err != nil {
			return nil, err
		}
		q = q.Where("id = ?", id)
	}
	var models []db.Subscription
	if err = q.Find(&models).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil
		}
		return nil, err
	}
	for _, _m := range models {
		m := _m
		rs = append(rs, &subscription.Resolver{
			Subscription: &m,
		})
	}
	return rs, nil
}

func (r *queryResolver) Group(args *struct{ Name string }) (rs *group.Resolver, err error) {
	var m db.Group
	if err = db.DB(context.TODO()).
		Model(&db.Group{}).
		Where("name = ?", args.Name).First(&m).Error; err != nil {
		return nil, err
	}
	return &group.Resolver{Group: &m}, nil
}
func (r *queryResolver) Groups(args *struct{ ID *graphql.ID }) (rs []*group.Resolver, err error) {
	q := db.DB(context.TODO()).
		Model(&db.Group{})
	if args.ID != nil {
		id, err := common.DecodeCursor(*args.ID)
		if err != nil {
			return nil, err
		}
		q = q.Where("id = ?", id)
	}
	var models []db.Group
	if err = q.Find(&models).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil
		}
		return nil, err
	}
	for _, _m := range models {
		m := _m
		rs = append(rs, &group.Resolver{
			Group: &m,
		})
	}
	return rs, nil
}
func (r *queryResolver) Nodes(args *struct {
	ID             *graphql.ID
	SubscriptionID *graphql.ID
	First          *int32
	After          *graphql.ID
}) (rs *node.ConnectionResolver, err error) {
	return node.NewConnectionResolver(args.ID, args.SubscriptionID, args.First, args.After)
}
