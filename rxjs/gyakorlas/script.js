const { interval, fromEvent, from, of, ajax } = rxjs;
const { map, take, switchMap, catchError, filter, tap, mergeMap } = rxjs.operators;

const btn = document.getElementById('btn');
const output = document.getElementById('output');

of('alma', 'banán', 'citrom').subscribe((gyumi) => {
    console.log('gyümölcs:', gyumi);
});

from([10,20,30]).subscribe((n) => console.log('szám', n));

from([1,2,3,4,5]).pipe(map(x => x * 10)).subscribe((x) => console.log('tízesére: ', x));