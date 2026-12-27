# How right are the written-out videos?

Asked by Khalid on 2026-12-27 ("make sure its accurate. Accuracy is very very important there"). The workflow "Transcript accuracy" lets the
free speech models write out speech whose text is known: six minutes from each of eleven earnings calls (Rev's Earnings-21, CC BY-SA 4.0), and
made-up market talk read by four free voices. Two ways of writing one thing ("$2.5 million", "two point five million dollars") count as the same.

Real calls, 9,900 words, 363 numbers, 186 names, 142 tickers and codes (Dec 27, 2026):

| model, playing speed | words wrong | numbers right | names right | tickers and codes right | download |
|---|---|---|---|---|---|
| Whisper base, 1.5 (used until Dec 27) | 15.4% | 87.2% | 60.1% | 57.9% | 80 MB |
| Whisper base, normal speed (now) | 9.9% | 94.2% | 67.7% | 70.4% | 80 MB |
| Whisper small, normal speed | 6.6% | 92.3% (older count) | 78.5% | 86.6% | 250 MB |
| Whisper large v3 turbo, normal speed | 5.1% | 90.9% (older count) | 85.5% | 85.2% | about 1,100 MB, 13 times slower |
| Parakeet 0.6B v2, 1.5 | 6.1% | see note | 75.7% | 77.6% | 650 MB |
| Parakeet 0.6B v2, normal speed (after his yes) | 4.2% | 97.0% | 83.9% | 88.0% | 650 MB |

Note: that run was scored before "six hundred thousand" and "600,000" counted as one number, so its figure is left out.

The marks (`doubts.js`): of what Whisper base got wrong, a second reading by Parakeet marks 13 of 20 numbers, 47 of 61 names and 38 of 44
tickers, and 134 of its 146 marks stand on a real mistake. On a perfect text one listener alone puts 57 needless marks in 10,000 words, and two
that must agree put 13; so captions a person wrote are marked only where both listeners heard the same other thing.

The app itself, with both models, on six minutes of two of the calls played in its hidden window: 5.4% and 2.1% of the words wrong, and
less than two minutes of work for the six on four cores.

Not measured here: YouTube's own automatic captions (no run of ours opens YouTube). The app measures them video by video, by listening.
