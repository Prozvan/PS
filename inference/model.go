package inference

import (
	"context"
	"os"
	"sync"

	llama "github.com/liminalpurple/llama-go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Omejeno število konteksov za pogovore
type LlamaContext struct {
	ctx *llama.Context

	// Ali je trenutno uporabljen
	in_use bool

	// Kdaj je bil ta kontekst nazadnje uporabljen (za LRU)
	last_used int64

	// Default je število 0
	user_id int64
}

// Struct modela za posredovanje inferenčnem strežniku (hranimo kontekst in opcije)
type LlamaModel struct {

	// Vsi konteksi tega modela (imel bom 3)
	contexts []*LlamaContext
	model    *llama.Model

	// Za spreminjaje vrednosti kasneje
	mu sync.Mutex
	// Globalni števec (za LRU)
	count int64
}

// Nalaganje modela, za katerega je podana pot (javna funkcija)
func NewModel(pathOfModel string) (*LlamaModel, error) {

	// Print only errors from llama.cpp (dejansko samo erroje izpisuje -> nič drugega)
	os.Setenv("LLAMA_LOG", "error")
	llama.InitLogging()

	// Naloži model (uteži) in pove, da uporabljamo model na CPU
	model, err := llama.LoadModel(pathOfModel, llama.WithGPULayers(0))

	// Če napaka, jo vrnemo v inference in tam izpišemo
	if err != nil {
		return nil, err
	}

	// Struct modela za posredovanje inferenčnem strežniku
	modelStruct := &LlamaModel{
		model: model,
	}

	// Omejeno število konteksov - 3
	for i := 0; i < 3; i++ {

		// Ustvari konteks za modela (4096 tokenov in 4 niti iz procesorja) - delovni spomin
		ctx, err := model.NewContext(
			llama.WithContext(4096),
			llama.WithThreads(4),
		)

		if err != nil {
			// Zapremo model, če težava s kontekstom
			modelStruct.Close()
			return nil, err
		}

		modelStruct.contexts = append(modelStruct.contexts, &LlamaContext{
			ctx: ctx,
		})

	}

	// Vrnemo - Struct modela za posredovanje inferenčnem strežniku
	return modelStruct, nil
}

// _______________________________________________________________
// Dodelitev konteksta in LRU (Least recently used)

func giveContext(m *LlamaModel, user_id int64) (*LlamaContext, error) {

	// Nočem da 2 procesa hkrati spreminjata/shranjujeta
	m.mu.Lock()
	defer m.mu.Unlock()

	// Ali ima ta uporabink že kontekst
	for _, ct := range m.contexts {

		// Ali enak uporabnik
		if ct.user_id == user_id {

			// Uporablja kontekt druga zahteva tega uporabnika
			if ct.in_use {
				return nil, status.Error(codes.ResourceExhausted, "Context for this user is used in the moment")
			}

			// Ni v uporabi
			// Inkrementiram globalni števec (da vemo kdaj je v uporabi bil ta kontekst)
			m.count++
			ct.last_used = m.count

			// Nastavim, da je zaseden context
			ct.in_use = true

			return ct, nil

		}
	}

	// Ta uporabnik nima dodeljenega konteksta (poiskati ali je še kater na voljo)
	// Če je slučajno še kakšen kontekst na voljo
	for _, ct := range m.contexts {

		if ct.user_id == 0 && ct.in_use == false {

			// Nastavimo posodobitev
			ct.user_id = user_id
			ct.in_use = true
			m.count++
			ct.last_used = m.count

			return ct, nil
		}
	}

	// Ni nobenega na voljo => LRU strategija
	var izbran *LlamaContext
	for _, ct := range m.contexts {

		// Nesme biti trenutno zaseden
		if ct.in_use == false {

			// Če je bil kater kontekst še prej nazadnje uporabljen ALI še ni nobenega shranjenega
			if izbran == nil || ct.last_used < izbran.last_used {
				izbran = ct
			}
		}
	}

	// Na koncu ni bil noben kontekst izbran -> vrnem error
	if izbran == nil {
		return nil, status.Error(codes.ResourceExhausted, "No free model context available right now")
	}

	izbran.user_id = user_id
	izbran.in_use = true
	m.count++
	izbran.last_used = m.count

	return izbran, nil
}

func releaseContext(m *LlamaModel, c *LlamaContext) {

	m.mu.Lock()

	// Za LRU
	m.count++
	c.last_used = m.count

	// Ker je released kontekst
	c.in_use = false

	// user_id ne spremenimo, saj si zapomni kontekst, razen če ga zamenja LRU

	m.mu.Unlock()
}

// _________________________________________________________________

func shorthenHistory(
	ctx *llama.Context, model *llama.Model, history []llama.ChatMessage, opts llama.ChatOptions,
) ([]llama.ChatMessage, string, error) {

	// Kopiranje
	shortHistory := append([]llama.ChatMessage(nil), history...)

	// v neskončni zanki dokler nismo v mejah velikosti konteksta
	for {

		// Oblikujemo celotno zgodovino v nek niz, ki ga model razume
		prompt, err := model.FormatChatPrompt(shortHistory, opts)
		if err != nil {
			return nil, "", err
		}

		// Tokeniziram
		promptTokens, err := ctx.Tokenize(prompt)
		if err != nil {
			return nil, "", err
		}

		// Če je dani kontekst v model manjši od MAX tokens (za zgodovino + odgovor)
		// +256 -> za odgovor (toliko je maks generiran odgovor model-a)
		if len(promptTokens)+256 <= 4096 {
			return shortHistory, prompt, nil
		}

		// Odstranitev najstarejšega para (user in assistant)
		if len(shortHistory) >= 3 {
			shortHistory = append(shortHistory[:1], shortHistory[3:]...)
		} else {
			// Ni več prostora (že samo sistemsko sporočilo je predolgo)
			return nil, "", status.Error(codes.OutOfRange, "prompt longer than a given context")
		}

	}

}

// ______________________________________________________________________________

// Vprašamo model (ctx je kontekst od Llame, ctxGo pa za zahteve od GO)
func (m *LlamaModel) Chat(ctxGo context.Context, user_id int64,
	history []llama.ChatMessage) (string, int32, int32, error) {

	// Dobim kontekst
	c, err := giveContext(m, user_id)
	if err != nil {
		return "", 0, 0, err
	}

	// Sprostim kontekst
	defer releaseContext(m, c)

	// 256 MaxTokens -> da ne generira dolgih besedil (samo 4096 tokenov za kontekst)
	opts := llama.ChatOptions{
		MaxTokens:      llama.Int(256),    // Max Answer tokens
		EnableThinking: llama.Bool(false), // Disable thinking
	}

	// Preverimo prostor za odgovor (krajše od konteksta 4096)
	Shorthistory, prompt, err := shorthenHistory(c.ctx, m.model, history, opts)
	if err != nil {
		return "", 0, 0, err
	}

	// Pošljemo novo sporočilo (dodano v zgodovino, torej celoten pogovor) in opcije
	// Vrne generiran odgovor
	reply, err := c.ctx.Chat(ctxGo, Shorthistory, opts)
	if err != nil {
		return "", 0, 0, err
	}

	// Preverimo, če je kontekst še veljaven (oz kakšna napaka z njemu) - Preden shranimo podatke
	// context.Canceled – request was canceled.
	err1 := ctxGo.Err()
	if err1 != nil {
		return "", 0, 0, err1
	}

	// Tokens for generated odgovor
	answerTokens, err := c.ctx.Tokenize(reply.Content)
	if err != nil {
		return "", 0, 0, err
	}

	// Preštejemo vse token-e do zdaj (razen odgovora od model-a za trenutno vprašanje)
	promptTokens, err := c.ctx.Tokenize(prompt)
	if err != nil {
		return "", 0, 0, err
	}

	// Vrne odgovor
	return reply.Content, int32(len(promptTokens)), int32(len(answerTokens)), nil
}

// Zapiranje modela, na koncu (v inferenčnem strežniku) - POTREBNO
func (m *LlamaModel) Close() {

	// Najprej zapremo kontekste
	for _, ct := range m.contexts {

		ct.ctx.Close()
	}

	// Nato pa tudi model
	m.model.Close()
}
