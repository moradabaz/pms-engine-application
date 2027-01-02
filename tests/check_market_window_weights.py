"""Run in the platform Flink image to verify emitted market weights."""
from types import SimpleNamespace
from unittest.mock import Mock
from market_pulse_job.market_pulse import MarketPulseAggregateFunction, MarketPulseSinkFunction

aggregate=MarketPulseAggregateFunction()
accumulator=aggregate.create_accumulator()
for rate,weight in ((80,1),(200,9)):
    event=SimpleNamespace(pricing=SimpleNamespace(avg_nightly_rate=rate),
                          market_context=SimpleNamespace(sample_size=weight))
    accumulator=aggregate.add(event,accumulator)
assert len(accumulator)==5,'Savepoint accumulator layout changed'
result=aggregate.get_result(accumulator)
assert result['avg_price_eur']==188
assert result['sample_count']==2
assert result['sample_size_total']==10
writer=MarketPulseSinkFunction('test','http://unused')
writer.client=Mock()
writer.map({**result,'segment_key':'test','window_start':'start','window_end':'end'})
item=writer.client.put_item.call_args.kwargs['Item']
assert item['sample_size_total']=={'N':'10.0'} or item['sample_size_total']=={'N':'10'}
print('PASS: weighted mean=188, sample_size_total=10 in result and DynamoDB item; accumulator unchanged')
