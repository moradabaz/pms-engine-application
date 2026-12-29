# Application module boundaries

The API remains one FastAPI process. `app/main.py` registers the feature routers and serves the static UI. Each feature owns its HTTP contract and product logic; `app/infrastructure` owns external database clients.

| Feature | Responsibility | Data source |
| --- | --- | --- |
| Portfolio | List portfolios, apartments and overview counts | PostgreSQL PMS and public market segments |
| Calendar | Combine bookings, current pricing settings and nightly decisions | PostgreSQL PMS and DynamoDB |
| Reservations | Create and cancel reservations | PostgreSQL PMS |
| Pricing | Update manager strategy and manual overrides; validate decisions before display | PostgreSQL PMS and DynamoDB |
| Analytics | Operational indicators and recent market windows | PostgreSQL PMS and DynamoDB |
| Health | Database reachability and pricing feed configuration | PostgreSQL and environment |

`app/infrastructure/postgres.py` centralizes connection creation. `app/infrastructure/dynamodb.py` owns table selection, key conditions and pagination. The calendar validates each DynamoDB decision against the current strategy and override from PostgreSQL before returning it to the UI. The UI uses separate formatting and price explanation modules, with CSS loaded as a stylesheet.

This extraction keeps the current API paths and response shapes. SQL is held in each feature repository. Route handlers own HTTP validation and error mapping; pricing decision validation is a separate pure function. The present tenant selector is for a demo and is not authentication.
