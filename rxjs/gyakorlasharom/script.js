const { interval, fromEvent, from, of, ajax } = rxjs;
const { map, take, switchMap, catchError, filter, tap, mergeMap } = rxjs.operators;

const btn = document.getElementById('btn');
const cInput = document.getElementById('celsiusInput');

fromEvent(cInput,'input').pipe(
    map((x) =>(x.target.element.cInput.value*1,8)+32)
).subscribe(x => {console.log(x + "°F")})