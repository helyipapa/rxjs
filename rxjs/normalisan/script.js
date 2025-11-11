const { interval, fromEvent, from, of, ajax, combineLatest, throwError } = rxjs;
const { map, take, switchMap, catchError, filter, tap, mergeMap, debounceTime, distinctUntilChanged, delay } = rxjs.operators;

// DOM elements
const btn = document.getElementById('btn');
const stopBtn = document.getElementById('stopBtn');
const timeDisplay = document.getElementById('timeDisplay');
const counterAll = document.getElementById('counterAll');
const counterEven = document.getElementById('counterEven');
const clickSeq = document.getElementById('clickSeq');
const searchInput = document.getElementById('search');
const searchResults = document.getElementById('searchResults');
const apiStatus = document.getElementById('apiStatus');
const combineOutput = document.getElementById('combineOutput');

// 1 & 2: idő kijelzése 1s-ként, Stop gombbal takeUntil
const stop$ = fromEvent(stopBtn, 'click');
const time$ = interval(1000).pipe(
  map(() => new Date().toLocaleTimeString()),
  takeUntil(stop$)
);

time$.subscribe(t => {
  if (timeDisplay) timeDisplay.textContent = t;
});

// 3: kattintáskor indít egy 5 értékű sorozatot, minden érték *2
const start$ = fromEvent(btn, 'click');
start$.pipe(
  mergeMap(() => interval(500).pipe(
    take(5),
    map(n => n * 2)
  ))
).subscribe(v => {
  if (clickSeq) clickSeq.textContent = 'Sorozat érték: ' + v;
});

// 4: számláló gombnyomásra, újraindul Start gombbal (switchMap)
start$.pipe(
  switchMap(() => interval(1000))
).subscribe(n => {
  if (counterAll) counterAll.textContent = 'Számláló: ' + n;
});

// 5: csak páros számok mutatása
start$.pipe(
  switchMap(() => interval(1000))
).pipe(
  filter(n => n % 2 === 0)
).subscribe(n => {
  if (counterEven) counterEven.textContent = 'Páros szám: ' + n;
});

// 6: input esemény figyelése, minden beírt karakterlánc konzolba
fromEvent(searchInput, 'input').pipe(
  map(e => e.target.value)
).subscribe(val => {
  console.log('Input:', val);
});

// 7: késleltetett keresés debounceTime + distinctUntilChanged
const debouncedInput$ = fromEvent(searchInput, 'input').pipe(
  map(e => e.target.value),
  debounceTime(1000),
  distinctUntilChanged()
);

debouncedInput$.subscribe(val => {
  if (searchResults) searchResults.textContent = 'Debounced: ' + val;
});

// 8 & 9: fakeApi with random delay and occasional error, switchMap to cancel previous
function fakeApi(query) {
  const delayMs = Math.floor(Math.random() * 1000) + 1000; // 1-2s
  return of([`Result for "${query}" - A`, `Result for "${query}" - B`]).pipe(
    delay(delayMs),
    mergeMap(results => {
      if (Math.random() < 0.3) {
        return throwError(() => new Error('Random API error'));
      }
      return of(results);
    })
  );
}

debouncedInput$.pipe(
  tap(() => { if (apiStatus) apiStatus.textContent = 'Loading...'; }),
  switchMap(q => fakeApi(q).pipe(
    catchError(err => {
      if (apiStatus) apiStatus.textContent = '⚠️ Hiba történt, próbáld újra!';
      return of([]);
    })
  ))
).subscribe(results => {
  if (apiStatus) apiStatus.textContent = '';
  if (searchResults) searchResults.textContent = results.length ? results.join('; ') : '';
});

// 10: combineLatest színek és formák
const colors = ['piros', 'zöld', 'kék'];
const shapes = ['kör', 'négyzet', 'háromszög'];

const colors$ = interval(2000).pipe(map(i => colors[i % colors.length]));
const shapes$ = interval(3000).pipe(map(i => shapes[i % shapes.length]));

combineLatest([colors$, shapes$]).subscribe(([c, s]) => {
  if (combineOutput) combineOutput.textContent = `Mostani kombináció: ${c} ${s}`;
});