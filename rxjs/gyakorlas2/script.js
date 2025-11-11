const { interval, fromEvent, from, of, ajax, timer, combineLatest } = rxjs;
const { map, take, switchMap, catchError, filter, tap, mergeMap, takeUntil, debounceTime, distinctUntilChanged, takeWhile } = rxjs.operators;

const startBtn = document.getElementById('btn');
const stopBtn = document.getElementById('stopBtn');
const output = document.getElementById('output');

const searchInput = document.getElementById('search');

const fakeApi = (query) => {
    const delayMs = 1000 + Math.floor(Math.random() * 1000);
    return timer(delayMs).pipe(
        map(() => {
            if (Math.random() < 0.3) throw new Error('Random API error');
            return { query, results: [`${query} - result 1`, `${query} - result 2`], delayMs };
        })
    );
};

fromEvent(searchInput, 'input').pipe(
    map(e => e.target.value),
    debounceTime(1000),
    distinctUntilChanged(),
    switchMap(query =>
        fakeApi(query).pipe(
            catchError(err => {
                output.textContent = ' Hiba történt, próbáld újra!';
                return of(null);
            })
        )
    )
).subscribe(res => {
    if (!res) return;
    console.log('API response:', res);
    output.textContent = res.results.join(', ');
});

const clock$ = fromEvent(startBtn, 'click').pipe(
    switchMap(() =>
        interval(1000).pipe(
            map(() => new Date().toLocaleTimeString()),
            takeUntil(fromEvent(stopBtn, 'click'))
        )
    )
);

clock$.subscribe(time => {
    output.textContent = time;
});

const seq$ = fromEvent(startBtn, 'click').pipe(
    switchMap(() => 
        interval(1000).pipe(
            take(5),
            map(v => v * 2)
        )
    )
);

seq$.subscribe(val => {
    const el = document.createElement('div');
    el.textContent = val;
    output.appendChild(el);
});

const counterEl = document.createElement('div');
counterEl.id = 'counter';
counterEl.style.fontWeight = 'bold';
output.appendChild(counterEl);

const counter$ = fromEvent(startBtn, 'click').pipe(
    switchMap(() =>
        timer(0, 1000).pipe(
            filter(i => i % 2 === 0),
            map(i => i)
        )
    )
);

counter$.subscribe(n => {
    counterEl.textContent = `Counter: ${n}`;
});

const colors = ['piros', 'zöld', 'kék'];
const shapes = ['kör', 'négyzet', 'háromszög'];

const colors$ = interval(2000).pipe(
    map(i => colors[i % colors.length])
);

const shapes$ = interval(3000).pipe(
    map(i => shapes[i % shapes.length])
);

const combosEl = document.createElement('div');
combosEl.id = 'combos';
combosEl.style.marginTop = '8px';
output.appendChild(combosEl);

combineLatest([colors$, shapes$]).subscribe(([color, shape]) => {
    combosEl.textContent = `Mostani kombináció: ${color} ${shape}`;
});

const stopperStartBtn = document.getElementById('stopperStart');
const stopperStopBtn = document.getElementById('stopperStop');
const progressEl = document.getElementById('progress');
const stopperDisplay = document.getElementById('stopperDisplay');

const stopperStop$ = fromEvent(stopperStopBtn, 'click');

const stopper$ = fromEvent(stopperStartBtn, 'click').pipe(
    switchMap(() =>
        interval(1000).pipe(
            map(i => i + 1),
            map(i => Math.min(i, 100)),
            takeUntil(stopperStop$),
            takeWhile(v => v <= 100)
        )
    )
);

stopper$.subscribe({
    next: v => {
        progressEl.value = v;
        stopperDisplay.textContent = `Progress: ${v}%`;
        if (v === 100) stopperDisplay.textContent = 'Completed';
    }
});

stopperStop$.subscribe(() => {
    progressEl.value = 0;
    stopperDisplay.textContent = 'Stopped';
});



