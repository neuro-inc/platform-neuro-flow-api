# Platform Neuro Flow Api

## Local Development

To install dependencies:
```shell
make setup
```
To lint and format code:
```shell
make lint
```
To run the unit test suite:
```shell
make test_unit
```
To run the integration test suite:
```shell
make test_integration
```

## Permission backend

Platform Auth is the default for permission checks and project listings.
To use Platform Admin, set the Helm value `platform.adminUrl` to the Admin API base URL.
For deployments without Helm, set `NP_NEURO_FLOW_API_PLATFORM_ADMIN_URL`.
Clear the setting to restore permission checks and listings through Platform Auth.
Keep the Platform Auth URL and service token configured for request authentication.
