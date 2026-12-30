package registry_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/iskorotkov/avro/v2"
	"github.com/iskorotkov/avro/v2/registry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newReferenceServer serves fixed registry responses by request path.
func newReferenceServer(t *testing.T, responses map[string]any) *registry.Client {
	t.Helper()

	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		resp, ok := responses[r.URL.Path]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	t.Cleanup(s.Close)

	client, err := registry.NewClient(s.URL)
	require.NoError(t, err)
	return client
}

// Each test uses its own namespace because parsed types go into the global avro.DefaultSchemaCache.

func TestClient_GetSchemaResolvesReferences(t *testing.T) {
	client := newReferenceServer(t, map[string]any{
		"/schemas/ids/2": map[string]any{
			"schema": `{"type":"record","name":"Order","namespace":"refs.missing","fields":[
				{"name":"address","type":"refs.missing.Address"}]}`,
			"references": []registry.SchemaReference{
				{Name: "refs.missing.Address", Subject: "address", Version: 1},
			},
		},
		"/subjects/address/versions/1": map[string]any{
			"schema": `{"type":"record","name":"Address","namespace":"refs.missing","fields":[
				{"name":"city","type":"string"}]}`,
		},
	})

	_, err := client.GetSchema(context.Background(), 2)

	require.NoError(t, err)
}

func TestClient_GetSchemaUsesReferencedVersion(t *testing.T) {
	const (
		addressV1 = `{"type":"record","name":"Address","namespace":"refs.version","fields":[
			{"name":"city","type":"string"},{"name":"street","type":"string"}]}`
		addressV2 = `{"type":"record","name":"Address","namespace":"refs.version","fields":[
			{"name":"street","type":"string"},{"name":"city","type":"string"}]}`
		order = `{"type":"record","name":"Order","namespace":"refs.version","fields":[
			{"name":"address","type":"refs.version.Address"}]}`
	)
	client := newReferenceServer(t, map[string]any{
		"/schemas/ids/2": map[string]any{
			"schema": order,
			"references": []registry.SchemaReference{
				{Name: "refs.version.Address", Subject: "address", Version: 1},
			},
		},
		"/subjects/address/versions/1": map[string]any{"schema": addressV1},
		"/subjects/address/versions/2": map[string]any{"schema": addressV2},
	})

	// Another part of the program loads version 2 first.
	_, err := client.GetSchemaByVersion(context.Background(), "address", 2)
	require.NoError(t, err)

	schema, err := client.GetSchema(context.Background(), 2)
	require.NoError(t, err)

	// The message was written with version 1, so city comes before street.
	data := []byte("\x0cRiyadh\x0eOlaya 1")
	var got struct {
		Address struct {
			City   string `avro:"city"`
			Street string `avro:"street"`
		} `avro:"address"`
	}
	require.NoError(t, avro.Unmarshal(schema, data, &got))

	assert.Equal(t, "Riyadh", got.Address.City)
	assert.Equal(t, "Olaya 1", got.Address.Street)
}

func TestClient_GetSchemaKeepsReferencedVersionsApart(t *testing.T) {
	const order = `{"type":"record","name":"Order","namespace":"refs.apart","fields":[
		{"name":"address","type":"refs.apart.Address"}]}`
	refTo := func(version int) []registry.SchemaReference {
		return []registry.SchemaReference{{Name: "refs.apart.Address", Subject: "address", Version: version}}
	}
	client := newReferenceServer(t, map[string]any{
		"/schemas/ids/1": map[string]any{"schema": order, "references": refTo(1)},
		"/schemas/ids/2": map[string]any{"schema": order, "references": refTo(2)},
		"/subjects/address/versions/1": map[string]any{
			"schema": `{"type":"record","name":"Address","namespace":"refs.apart","fields":[
				{"name":"city","type":"string"},{"name":"street","type":"string"}]}`,
		},
		"/subjects/address/versions/2": map[string]any{
			"schema": `{"type":"record","name":"Address","namespace":"refs.apart","fields":[
				{"name":"street","type":"string"},{"name":"city","type":"string"}]}`,
		},
	})

	type address struct {
		City   string `avro:"city"`
		Street string `avro:"street"`
	}
	type orderValue struct {
		Address address `avro:"address"`
	}
	want := orderValue{Address: address{City: "Riyadh", Street: "Olaya 1"}}

	for id, data := range map[int]string{
		1: "\x0cRiyadh\x0eOlaya 1",
		2: "\x0eOlaya 1\x0cRiyadh",
	} {
		schema, err := client.GetSchema(context.Background(), id)
		require.NoError(t, err)

		var got orderValue
		require.NoError(t, avro.Unmarshal(schema, []byte(data), &got))
		assert.Equal(t, want, got)
	}
	assert.Nil(t, avro.DefaultSchemaCache.Get("refs.apart.Address"))
}

func TestClient_ResolvesNestedReferences(t *testing.T) {
	order := map[string]any{
		"schema": `{"type":"record","name":"Order","namespace":"refs.nested","fields":[
			{"name":"address","type":"refs.nested.Address"},{"name":"country","type":"refs.nested.Country"}]}`,
		"references": []registry.SchemaReference{
			{Name: "refs.nested.Address", Subject: "address", Version: 1},
			{Name: "refs.nested.Country", Subject: "country", Version: 1},
		},
	}
	client := newReferenceServer(t, map[string]any{
		"/schemas/ids/1":                  order,
		"/subjects/order/versions/1":      order,
		"/subjects/order/versions/latest": order,
		"/subjects/address/versions/1": map[string]any{
			"schema": `{"type":"record","name":"Address","namespace":"refs.nested","fields":[
				{"name":"country","type":"refs.nested.Country"}]}`,
			"references": []registry.SchemaReference{
				{Name: "refs.nested.Country", Subject: "country", Version: 1},
			},
		},
		"/subjects/country/versions/1": map[string]any{
			"schema": `{"type":"record","name":"Country","namespace":"refs.nested","fields":[
				{"name":"code","type":"string"}]}`,
		},
	})
	ctx := context.Background()

	tests := map[string]func() (avro.Schema, error){
		"GetSchema":          func() (avro.Schema, error) { return client.GetSchema(ctx, 1) },
		"GetSchemaByVersion": func() (avro.Schema, error) { return client.GetSchemaByVersion(ctx, "order", 1) },
		"GetLatestSchema":    func() (avro.Schema, error) { return client.GetLatestSchema(ctx, "order") },
		"GetSchemaInfo": func() (avro.Schema, error) {
			info, err := client.GetSchemaInfo(ctx, "order", 1)
			return info.Schema, err
		},
		"GetLatestSchemaInfo": func() (avro.Schema, error) {
			info, err := client.GetLatestSchemaInfo(ctx, "order")
			return info.Schema, err
		},
	}
	for name, get := range tests {
		t.Run(name, func(t *testing.T) {
			schema, err := get()

			require.NoError(t, err)
			assert.Equal(t, "refs.nested.Order", schema.(avro.NamedSchema).FullName())
		})
	}
}

func TestClient_GetSchemaRejectsReferenceRedefinedInline(t *testing.T) {
	client := newReferenceServer(t, map[string]any{
		"/schemas/ids/1": map[string]any{
			"schema": `{"type":"record","name":"Order","namespace":"refs.inline","fields":[
				{"name":"address","type":"refs.inline.Address"},{"name":"customer","type":"refs.inline.Customer"}]}`,
			"references": []registry.SchemaReference{
				{Name: "refs.inline.Address", Subject: "address", Version: 1},
				{Name: "refs.inline.Customer", Subject: "customer", Version: 1},
			},
		},
		"/subjects/address/versions/1": map[string]any{
			"schema": `{"type":"record","name":"Address","namespace":"refs.inline","fields":[
				{"name":"city","type":"string"},{"name":"street","type":"string"}]}`,
		},
		// Customer defines its own Address, with the fields in another order.
		"/subjects/customer/versions/1": map[string]any{
			"schema": `{"type":"record","name":"Customer","namespace":"refs.inline","fields":[
				{"name":"address","type":{"type":"record","name":"Address","fields":[
					{"name":"street","type":"string"},{"name":"city","type":"string"}]}}]}`,
		},
	})

	_, err := client.GetSchema(context.Background(), 1)

	assert.ErrorContains(t, err, "conflicting definitions of refs.inline.Address")
}

func TestClient_GetSchemaReferenceErrors(t *testing.T) {
	const address = `{"type":"record","name":"Address","namespace":"refs.errors","fields":[
		{"name":"city","type":"string"}]}`
	const customer = `{"type":"record","name":"Customer","namespace":"refs.errors","fields":[
		{"name":"address","type":"refs.errors.Address"}]}`
	addressRef := func(version int) registry.SchemaReference {
		return registry.SchemaReference{Name: "refs.errors.Address", Subject: "address", Version: version}
	}
	client := newReferenceServer(t, map[string]any{
		"/schemas/ids/1": map[string]any{
			"schema":     customer,
			"references": []registry.SchemaReference{addressRef(3)},
		},
		"/schemas/ids/2": map[string]any{
			"schema": `{"type":"record","name":"Order","namespace":"refs.errors","fields":[
				{"name":"address","type":"refs.errors.Address"},{"name":"customer","type":"refs.errors.Customer"}]}`,
			"references": []registry.SchemaReference{
				addressRef(1),
				{Name: "refs.errors.Customer", Subject: "customer", Version: 1},
			},
		},
		"/schemas/ids/3": map[string]any{
			"schema":     customer,
			"references": []registry.SchemaReference{addressRef(4)},
		},
		"/subjects/address/versions/1": map[string]any{"schema": address},
		"/subjects/address/versions/2": map[string]any{
			"schema": `{"type":"record","name":"Address","namespace":"refs.errors","fields":[
				{"name":"street","type":"string"}]}`,
		},
		"/subjects/address/versions/4": map[string]any{"schema": `{"type":"record"}`},
		"/subjects/customer/versions/1": map[string]any{
			"schema":     customer,
			"references": []registry.SchemaReference{addressRef(2)},
		},
	})

	_, err := client.GetSchema(context.Background(), 1)
	var regErr registry.Error
	require.ErrorAs(t, err, &regErr)
	assert.Equal(t, http.StatusNotFound, regErr.StatusCode)
	assert.ErrorContains(t, err, "getting reference refs.errors.Address")

	_, err = client.GetSchema(context.Background(), 2)
	assert.ErrorContains(t, err, "conflicting definitions of refs.errors.Address")

	_, err = client.GetSchema(context.Background(), 3)
	assert.ErrorContains(t, err, "parsing reference refs.errors.Address")
}
