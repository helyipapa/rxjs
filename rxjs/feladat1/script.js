const { interval, fromEvent, from, of, ajax, combineLatest, throwError } = rxjs;
const { map, take, switchMap, catchError, filter, tap, mergeMap, debounceTime, distinctUntilChanged, delay } = rxjs.operators;

of(1, 2, 3, 4, 5).pipe(
    map(szam => szam *10)
).subscribe((szam) => {
    console.log('szamok:', szam);
});

of('alma', 'banán', 'citrom').pipe(
    map(gyumi => gyumi.toUpperCase())
).subscribe((gyumi) => {
    console.log('gyümölcs:', gyumi);
});

of(1, 2, 3, 4, 5).pipe(
    filter(szam1 => szam1 < 10)
).subscribe((szam1) => {
    console.log('szamok:', szam1);
});

from([2,3,4,10,12,15]).pipe(
    filter(szam2 => szam2 % 2 === 0),
    map(szam2 => szam2*szam2)
).subscribe((szam2) => {
    console.log('szamok:',szam2)
});

interval(1000).pipe(
    take(5)
).subscribe((x) => console.log(x+1));

of('A','B','C').pipe(
    tap((x) => console.log("epp most jott",x))
).subscribe();

from([1,2,3,4,]).pipe(
    tap((x) => console.log(x)),
    map(x => x*2)
).subscribe((x) => console.log(x));





from([1000,2000,3000]).pipe(
    mergeMap(ms => interval(ms).pipe(take(1), map(() => ms)))
).subscribe(console.log);

fromEvent(document.getElementById('search'),'input').pipe(
    switchMap(e => ajax.getJson('https://api.exemple.com?q=${e.target.value}'))
).subscribe(console.log);

interval(2000).pipe(
    switchMap(i => interval(500).pipe(take(3)))
).subscribe(console.log);

ajax.getJson('https://hibas-url.com').pipe(
    catchError(() => of('Hiba van fiam'))
).subscribe(console.log);

from(['url1','url12']).pipe(
    mergeMap(u => ajax.getJson(u)),
    catchError(() => of ('szar'))
).subscribe(console.log);

fromEvent(doccument,'click').pipe(
    filter(e => e.clientX < window.innerWidth / 2)
).subscribe(() => console.log('Bal oldal'));

fromEvent(document,'click').pipe(
    map(e => ({ x: e.clientX, y: e.clientY}))
).subscribe(console.log);

from(['users','posts','comments']).pipe(
    mergeMap(t => ajax.GetJson('https://jsonplaceholder.typicode.com/${t}'))
).subscribe(console.log);
