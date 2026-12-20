"""Extract scan and join counters from PostgreSQL EXPLAIN JSON."""


def joins(node):
    if 'Join Type' in node:
        yield dict(operation=node['Node Type'], kind=node['Join Type'],
                   output=node['Actual Rows'] * node['Actual Loops'],
                   removed=node.get('Rows Removed by Join Filter', 0) * node['Actual Loops'])
    for child in node.get('Plans', []):
        yield from joins(child)


def scans(node):
    if 'Relation Name' in node:
        loops = node['Actual Loops']
        yield dict(relation=node['Relation Name'], operation=node['Node Type'],
                   index=node.get('Index Name'), loops=loops,
                   output=node['Actual Rows'] * loops,
                   removed_filter=node.get('Rows Removed by Filter', 0) * loops,
                   removed_recheck=node.get('Rows Removed by Index Recheck', 0) * loops,
                   hits=node['Shared Hit Blocks'], reads=node['Shared Read Blocks'])
    for child in node.get('Plans', []):
        yield from scans(child)
