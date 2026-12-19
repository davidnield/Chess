from continuation import capped_stop,policy_price
import unittest,random

class ContinuationTests(unittest.TestCase):
    def test_outside_sibling_can_mask_leak(self):
        # Rare alternative with a high value makes the best-only check nonbinding.
        v=[(90,72,.50),(10,5,.90)]
        self.assertAlmostEqual(capped_stop(.5,100,77,.01,v,'best'),.77)
        self.assertAlmostEqual(capped_stop(.5,100,77,.01,v,'supported'),.50)
        self.assertAlmostEqual(capped_stop(.5,100,86,.01,[(90,81,.5),v[1]],'strict'),.50)
    def test_cannot_raise_pooled_stop(self):
        rng=random.Random(102)
        for _ in range(1000):
            moves=[(n,rng.randint(0,2*n)/2,rng.random())for n in (12,50,21)]
            engine=rng.random()
            h=sum(x[1]for x in moves)+rng.randint(0,17)
            args=(engine,100,h,.009,moves)
            capped=capped_stop(*args,'supported')
            self.assertLessEqual(capped,capped_stop(*args,'pooled')+1e-12)
            self.assertLessEqual(capped,max(x[2]for x in moves))
            self.assertGreaterEqual(capped,0.)
    def example(self,mode):
        # Each 100-game decision has a historically perfect move.
        # Reaching the second costs four. Reaching the third would require another six.
        group=lambda j:(0.,.4,[(1.,j,((0.,),(.9,),.5))])
        a={1:{'A':(.04,100,group(2))},2:{'B':(.06,90,group(3)),'C':(0.,10,(.2,.2,[]))},3:{'D':(0.,100,group(0))}}
        levels={i:(0,0,100,100,[])for i in a}
        points={(i,m):v[1]for i in a for m,v in a[i].items()}
        return policy_price(.09,0,mode,points,{i:((0.,),(1.,))for i in a},a,levels,{i:.5 for i in a},lambda z,r:z[1][0])
    def test_history_and_unobserved_wins(self):
        s,a,_=self.example('supported')
        self.assertAlmostEqual(s(1,8,()),.2)
        self.assertAlmostEqual(a(1,'A',8,()),.2)
        self.assertAlmostEqual(s(2,10,()),.83)
        self.assertAlmostEqual(s(2,10,(.04,)),.2)
        # An old concession rolls out at the subsequent move.
        self.assertAlmostEqual(s(1,8,(.04,0.,0.,0.)),.2)
        self.assertAlmostEqual(s(2,10,(.03,)),.83)
        with self.assertRaises(ValueError):a(2,'B',10,(.04,))
        with self.assertRaises(ValueError):s(2,10,(.11,))
    def test_edge_of_support(self):
        s,a,_=self.example('strict')
        self.assertAlmostEqual(s(3,14,()),.5)
        self.assertAlmostEqual(s(2,10,()),.47)
        self.assertAlmostEqual(s(3,28,()),.4)
        s,a,_=self.example('supported')
        self.assertAlmostEqual(s(3,14,()),.9)
    def test_multiple_layers(self):
        group=lambda j:(0.,.4,[(1.,j,((0.,),(.92,),.5))])
        graph={j:{'M':(0.,100,group(j+1))}for j in range(1,5)}
        graph[5]={'only':(0.,10,(.3,.5,[]))}
        pts={(i,m):v[1]for i,opts in graph.items()for m,v in opts.items()}
        levels={i:(0,0,100,100,[])for i in graph}
        for mode in ('strict','supported'):
            s,a,_=policy_price(.1,0,mode,pts,{},graph,levels,{},None)
            self.assertAlmostEqual(s(1,0,()),.3)
    def test_cycle_horizon(self):
        graph={1:{'M':(0.,100,(0.,.35,[(1.,1,None)]))}}
        s,a,_=policy_price(.08,0,'strict',{(1,'M'):100},{},graph,{1:(0,0,100,100,[])},{},None)
        self.assertAlmostEqual(s(1,0,()),.35)
    def test_malformed_subset(self):
        with self.assertRaises(ValueError):capped_stop(.5,100,50,.009,[(110,45,.8)],'strict')

if __name__=='__main__':unittest.main()
