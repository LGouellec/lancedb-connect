using LanceDb;

namespace LanceDbUnitTests;

public class LanceDbConnectionTest
{
    [Test]
    public async Task CreateOpenAndDropTable()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        Assert.That(connection.Uri, Is.Not.Empty);

        var name = TestSupport.UniqueName("table");
        using (var created = await connection.CreateEmptyTableAsync(name, TestSupport.IdAndVectorSchema(4)))
        {
            Assert.That(created.Name, Is.EqualTo(name));
        }

        Assert.That(await connection.TableNamesAsync(), Is.EqualTo(new[] { name }));

        using (var opened = await connection.OpenTableAsync(name))
        {
            Assert.That(await opened.CountRowsAsync(), Is.EqualTo(0UL));
        }

        await connection.DropTableAsync(name);
        Assert.That(await connection.TableNamesAsync(), Is.Empty);
    }

    [Test]
    public async Task OpeningMissingTableFails()
    {
        using var connection = await TestSupport.OpenConnectionAsync();

        var error = Assert.ThrowsAsync<LanceDbException>(
            () => connection.OpenTableAsync(TestSupport.UniqueName("missing"))
        );
        Assert.That(error!.Message, Does.Contain("was not found"));
    }

    [Test]
    public async Task RenameTableIsNotSupportedOnLanceDbOss()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        var name = TestSupport.UniqueName("table");
        (await connection.CreateEmptyTableAsync(name, TestSupport.IdAndVectorSchema(4))).Dispose();

        // LanceDB OSS rejects renames at runtime (it's a LanceDB Cloud/Enterprise feature); the
        // binding still passes the call through faithfully.
        var error = Assert.ThrowsAsync<LanceDbException>(
            () => connection.RenameTableAsync(name, TestSupport.UniqueName("table-renamed"))
        );
        Assert.That(error!.Message, Does.Contain("not supported"));
    }

    [Test]
    public async Task ConnectWithOptionsAppliesLocalOptions()
    {
        // Exercises the local-applicable subset of ConnectOptions end-to-end (manifest mode,
        // read consistency, storage/namespace-client options). The remote-only options
        // (ApiKey/OAuthConfig/ClientConfig/host overrides) can't be exercised against a local
        // path, but ToInterop() still runs for them via the object construction below.
        var options = new ConnectOptions(
            ManifestEnabled: false,
            ReadConsistencyIntervalMillis: 0,
            StorageOptions: new Dictionary<string, string>(),
            NamespaceClientProperties: new Dictionary<string, string>(),
            ClientConfig: new ClientConfig(
                TimeoutConfig: new TimeoutConfig(ConnectTimeoutMillis: 5_000),
                RetryConfig: new RetryConfig(Retries: 2),
                TlsConfig: new TlsConfig(AssertHostname: true)
            ),
            OAuthConfig: null
        );

        using var connection = await Connection.ConnectWithOptionsAsync(
            System.IO.Path.Combine(System.IO.Path.GetTempPath(), TestSupport.UniqueName("lancedb-uniffi-test")),
            options
        );

        Assert.That(connection.Uri, Is.Not.Empty);
        Assert.That(await connection.TableNamesAsync(), Is.Empty);
    }

    [Test]
    public async Task DropAllTablesClearsTheDatabase()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        for (var i = 0; i < 3; i++)
        {
            (await connection.CreateEmptyTableAsync(TestSupport.UniqueName("table"), TestSupport.IdAndVectorSchema(4))).Dispose();
        }
        Assert.That(await connection.TableNamesAsync(), Has.Length.EqualTo(3));

        await connection.DropAllTablesAsync();
        Assert.That(await connection.TableNamesAsync(), Is.Empty);
    }
}
