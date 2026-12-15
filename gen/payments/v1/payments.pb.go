// Package paymentsv1 contains the Go service stubs matching proto/payments/v1/payments.proto.
// Run `make proto` (`buf generate`) to regenerate standard protoc-gen-go + protoc-gen-go-grpc stubs.
package paymentsv1

import (
	"context"
	"encoding/json"

	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
)

// JSONCodecName enables out-of-the-box gRPC transport before running `buf generate` with protoc.
const JSONCodecName = "json"

type jsonCodec struct{}

func (jsonCodec) Marshal(v any) ([]byte, error)   { return json.Marshal(v) }
func (jsonCodec) Unmarshal(data []byte, v any) error { return json.Unmarshal(data, v) }
func (jsonCodec) Name() string                    { return JSONCodecName }

func init() {
	encoding.RegisterCodec(jsonCodec{})
}

type CreateAccountRequest struct {
	Code           string `json:"code"`
	AssetCode      string `json:"asset_code"`
	AccountType    string `json:"account_type"`
	AllowOverdraft bool   `json:"allow_overdraft"`
}

type AccountResponse struct {
	ID            string `json:"id"`
	TenantID      string `json:"tenant_id"`
	Code          string `json:"code"`
	AssetCode     string `json:"asset_code"`
	AccountType   string `json:"account_type"`
	NormalBalance string `json:"normal_balance"`
	Status        string `json:"status"`
}

type DepositRequest struct {
	AccountID string `json:"account_id"`
	Amount    string `json:"amount"`
	Asset     string `json:"asset"`
}

type JournalEntryResponse struct {
	ID            string `json:"id"`
	ReferenceType string `json:"reference_type"`
	ReferenceID   string `json:"reference_id"`
	Description   string `json:"description"`
	PostingsCount int32  `json:"postings_count"`
}

type GetBalanceRequest struct {
	AccountID string `json:"account_id"`
}

type BalanceResponse struct {
	AccountID     string `json:"account_id"`
	AssetCode     string `json:"asset_code"`
	PostedBalance string `json:"posted_balance"`
	Version       int64  `json:"version"`
}

type Destination struct {
	Type            string `json:"type"`
	AccountNumber   string `json:"account_number,omitempty"`
	RoutingNumber   string `json:"routing_number,omitempty"`
	IBAN            string `json:"iban,omitempty"`
	WalletAddress   string `json:"wallet_address,omitempty"`
	BeneficiaryName string `json:"beneficiary_name,omitempty"`
}

type CreatePaymentRequest struct {
	SourceAccountID string       `json:"source_account_id"`
	SourceAsset     string       `json:"source_asset"`
	SourceAmount    string       `json:"source_amount"`
	DestAsset       string       `json:"dest_asset,omitempty"`
	DestAmount      string       `json:"dest_amount,omitempty"`
	PreferredRailID string       `json:"preferred_rail_id,omitempty"`
	Destination     *Destination `json:"destination"`
	QuoteID         string       `json:"quote_id,omitempty"`
}

type GetPaymentRequest struct {
	PaymentID string `json:"payment_id"`
}

type PaymentLeg struct {
	ID          string `json:"id"`
	LegIndex    int32  `json:"leg_index"`
	LegType     string `json:"leg_type"`
	RailID      string `json:"rail_id"`
	ExternalRef string `json:"external_ref"`
	RailTxID    string `json:"rail_tx_id,omitempty"`
	AssetCode   string `json:"asset_code"`
	Amount      string `json:"amount"`
	Status      string `json:"status"`
	FailureCode string `json:"failure_code,omitempty"`
}

type PaymentResponse struct {
	ID              string        `json:"id"`
	TenantID        string        `json:"tenant_id"`
	SourceAccountID string        `json:"source_account_id"`
	SourceAsset     string        `json:"source_asset"`
	SourceAmount    string        `json:"source_amount"`
	DestAsset       string        `json:"dest_asset"`
	DestAmount      string        `json:"dest_amount"`
	DestRailID      string        `json:"dest_rail_id"`
	Status          string        `json:"status"`
	FailureReason   string        `json:"failure_reason,omitempty"`
	Legs            []*PaymentLeg `json:"legs,omitempty"`
}

type ListRailsRequest struct{}

type RailCapability struct {
	RailID                 string   `json:"rail_id"`
	RailType               string   `json:"rail_type"`
	SupportedAssets        []string `json:"supported_assets"`
	SupportsPayin          bool     `json:"supports_payin"`
	SupportsPayout         bool     `json:"supports_payout"`
	SupportsHostedRedirect bool     `json:"supports_hosted_redirect"`
	SettlementModel        string   `json:"settlement_model"`
}

type ListRailsResponse struct {
	Rails []*RailCapability `json:"rails"`
}

// PaymentsServiceServer is the gRPC server interface defined by payments.proto.
type PaymentsServiceServer interface {
	CreateAccount(context.Context, *CreateAccountRequest) (*AccountResponse, error)
	Deposit(context.Context, *DepositRequest) (*JournalEntryResponse, error)
	GetBalance(context.Context, *GetBalanceRequest) (*BalanceResponse, error)
	CreatePayment(context.Context, *CreatePaymentRequest) (*PaymentResponse, error)
	GetPayment(context.Context, *GetPaymentRequest) (*PaymentResponse, error)
	ListRails(context.Context, *ListRailsRequest) (*ListRailsResponse, error)
}

// RegisterPaymentsServiceServer binds the PaymentsService implementation onto a grpc.Server.
func RegisterPaymentsServiceServer(s grpc.ServiceRegistrar, srv PaymentsServiceServer) {
	s.RegisterService(&PaymentsServiceDesc, srv)
}

var PaymentsServiceDesc = grpc.ServiceDesc{
	ServiceName: "payments.v1.PaymentsService",
	HandlerType: (*PaymentsServiceServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "CreateAccount",
			Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				in := new(CreateAccountRequest)
				if err := dec(in); err != nil {
					return nil, err
				}
				if interceptor == nil {
					return srv.(PaymentsServiceServer).CreateAccount(ctx, in)
				}
				info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/payments.v1.PaymentsService/CreateAccount"}
				return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
					return srv.(PaymentsServiceServer).CreateAccount(ctx, req.(*CreateAccountRequest))
				})
			},
		},
		{
			MethodName: "Deposit",
			Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				in := new(DepositRequest)
				if err := dec(in); err != nil {
					return nil, err
				}
				if interceptor == nil {
					return srv.(PaymentsServiceServer).Deposit(ctx, in)
				}
				info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/payments.v1.PaymentsService/Deposit"}
				return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
					return srv.(PaymentsServiceServer).Deposit(ctx, req.(*DepositRequest))
				})
			},
		},
		{
			MethodName: "GetBalance",
			Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				in := new(GetBalanceRequest)
				if err := dec(in); err != nil {
					return nil, err
				}
				if interceptor == nil {
					return srv.(PaymentsServiceServer).GetBalance(ctx, in)
				}
				info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/payments.v1.PaymentsService/GetBalance"}
				return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
					return srv.(PaymentsServiceServer).GetBalance(ctx, req.(*GetBalanceRequest))
				})
			},
		},
		{
			MethodName: "CreatePayment",
			Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				in := new(CreatePaymentRequest)
				if err := dec(in); err != nil {
					return nil, err
				}
				if interceptor == nil {
					return srv.(PaymentsServiceServer).CreatePayment(ctx, in)
				}
				info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/payments.v1.PaymentsService/CreatePayment"}
				return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
					return srv.(PaymentsServiceServer).CreatePayment(ctx, req.(*CreatePaymentRequest))
				})
			},
		},
		{
			MethodName: "GetPayment",
			Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				in := new(GetPaymentRequest)
				if err := dec(in); err != nil {
					return nil, err
				}
				if interceptor == nil {
					return srv.(PaymentsServiceServer).GetPayment(ctx, in)
				}
				info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/payments.v1.PaymentsService/GetPayment"}
				return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
					return srv.(PaymentsServiceServer).GetPayment(ctx, req.(*GetPaymentRequest))
				})
			},
		},
		{
			MethodName: "ListRails",
			Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				in := new(ListRailsRequest)
				if err := dec(in); err != nil {
					return nil, err
				}
				if interceptor == nil {
					return srv.(PaymentsServiceServer).ListRails(ctx, in)
				}
				info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/payments.v1.PaymentsService/ListRails"}
				return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
					return srv.(PaymentsServiceServer).ListRails(ctx, req.(*ListRailsRequest))
				})
			},
		},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "payments/v1/payments.proto",
}
