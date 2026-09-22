using Interop = LanceDb.Interop;

namespace LanceDb;

/// <summary>TLS/mTLS settings for a LanceDB Cloud/Enterprise connection's HTTP client.</summary>
public sealed record TlsConfig(
    string? CertFile = null,
    string? KeyFile = null,
    string? SslCaCert = null,
    bool AssertHostname = true
)
{
    internal Interop.TlsConfig ToInterop() => new(CertFile, KeyFile, SslCaCert, AssertHostname);
}

/// <summary>
/// Timeout settings for a LanceDB Cloud/Enterprise connection's HTTP client. All durations
/// are milliseconds; absent means "use LanceDB's own default".
/// </summary>
public sealed record TimeoutConfig(
    ulong? TimeoutMillis = null,
    ulong? ConnectTimeoutMillis = null,
    ulong? ReadTimeoutMillis = null,
    ulong? PoolIdleTimeoutMillis = null
)
{
    internal Interop.TimeoutConfig ToInterop() =>
        new(TimeoutMillis, ConnectTimeoutMillis, ReadTimeoutMillis, PoolIdleTimeoutMillis);
}

/// <summary>Retry settings for a LanceDB Cloud/Enterprise connection's HTTP client.</summary>
public sealed record RetryConfig(
    byte? Retries = null,
    byte? ConnectRetries = null,
    byte? ReadRetries = null,
    float? BackoffFactor = null,
    float? BackoffJitter = null,
    ushort[]? Statuses = null
)
{
    internal Interop.RetryConfig ToInterop() =>
        new(Retries, ConnectRetries, ReadRetries, BackoffFactor, BackoffJitter, Statuses);
}

/// <summary>
/// HTTP client configuration for a LanceDB Cloud/Enterprise connection. See
/// <see cref="ConnectOptions.ClientConfig"/>.
/// </summary>
public sealed record ClientConfig(
    TimeoutConfig? TimeoutConfig = null,
    RetryConfig? RetryConfig = null,
    string? UserAgent = null,
    Dictionary<string, string>? ExtraHeaders = null,
    string? IdDelimiter = null,
    TlsConfig? TlsConfig = null,
    string? UserId = null,
    ulong? MaxBytesPerRequest = null,
    ulong? MaxRequestDurationMillis = null
)
{
    internal Interop.ClientConfig ToInterop() =>
        new(
            (this.TimeoutConfig ?? new TimeoutConfig()).ToInterop(),
            (this.RetryConfig ?? new RetryConfig()).ToInterop(),
            UserAgent,
            ExtraHeaders ?? new(),
            IdDelimiter,
            this.TlsConfig?.ToInterop(),
            UserId,
            MaxBytesPerRequest,
            MaxRequestDurationMillis
        );
}

/// <summary>OAuth authentication flow for <see cref="OAuthConfig"/>.</summary>
public abstract record OAuthFlow
{
    /// <summary>
    /// Client Credentials grant (service-to-service / M2M). Requires <see cref="OAuthConfig.ClientSecret"/>.
    /// </summary>
    public sealed record ClientCredentials : OAuthFlow;

    /// <summary>Azure Managed Identity via IMDS (Azure VMs, AKS, App Service, Azure Functions).</summary>
    public sealed record AzureManagedIdentity(string? ClientId = null) : OAuthFlow;

    internal Interop.OAuthFlow ToInterop() =>
        this switch
        {
            ClientCredentials => new Interop.OAuthFlow.ClientCredentials(),
            AzureManagedIdentity f => new Interop.OAuthFlow.AzureManagedIdentity(f.ClientId),
            _ => throw new LanceDbException($"Unsupported OAuthFlow: {GetType()}"),
        };
}

/// <summary>
/// OAuth configuration for a LanceDB Cloud/Enterprise connection. Token acquisition and
/// refresh are handled entirely by the underlying Rust client. Cannot be combined with
/// <see cref="ConnectOptions.ApiKey"/>.
/// </summary>
public sealed record OAuthConfig(
    string IssuerUrl,
    string ClientId,
    OAuthFlow Flow,
    string? ClientSecret = null,
    string[]? Scopes = null,
    ulong? RefreshBufferSecs = null
)
{
    internal Interop.OAuthConfig ToInterop() =>
        new(IssuerUrl, ClientId, ClientSecret, Scopes ?? [], Flow.ToInterop(), RefreshBufferSecs);
}
