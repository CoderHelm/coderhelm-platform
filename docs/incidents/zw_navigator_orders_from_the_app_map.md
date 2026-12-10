# zw. `zw_navigator_orders_from_the_app_map`

**What happened:** Navigator's "do X after Y" read only plans and pull requests. Runs already knew the team's app map, which shows which screens call which endpoint and which journeys pass through a file, but two tickets where one changed an endpoint and the other the screen that calls it were never ordered from it.

**The guarantee:** The wired answer reads the team's app map for order. A screen that calls an endpoint another ticket changes gives an order suggestion whose reason names the file and line on both sides, and nothing is a rule until a person accepts it. Each ticket says what it touches on the map. With no map, or one older than a month, the answer says so once and orders from plans and pull requests as before.
