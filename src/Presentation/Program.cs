using SellerRevenueService.Application.Extensions;
using SellerRevenueService.Infrastructure.Extensions;
using SellerRevenueService.Infrastructure.Migrations;
using SellerRevenueService.Infrastructure.Services;
using SellerRevenueService.Presentation;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddApplication();
builder.Services.AddInfrastructure(builder.Configuration);
builder.Services.AddHealthChecks().AddCheck<PostgresReadinessCheck>("postgres", timeout: TimeSpan.FromSeconds(3));
builder.Services.AddProblemDetails();
builder.Services.AddControllers();
builder.Services.AddGrpc();
builder.Services.AddSwaggerGen();

await using var app = builder.Build();
app.UseExceptionHandler();
app.UseSwagger();
app.UseSwaggerUI();
app.MapHealthChecks("/health/ready");
app.MapControllers();
app.MapGrpcService<GrpcRevenueService>();

RevenueMigrations.Migrate(app.Services);
await app.RunAsync();
